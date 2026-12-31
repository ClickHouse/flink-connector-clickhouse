package org.apache.flink.connector.clickhouse.table.catalog;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.DatabaseNotExistException;
import org.apache.flink.table.catalog.exceptions.FunctionNotExistException;
import org.apache.flink.table.catalog.exceptions.PartitionNotExistException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.table.catalog.exceptions.TableNotPartitionedException;
import org.apache.flink.table.catalog.stats.CatalogColumnStatistics;
import org.apache.flink.table.catalog.stats.CatalogTableStatistics;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The catalog over an in-memory stand-in for ClickHouse; the real server is the integration tests' part. */
class ClickHouseCatalogTest {

    private static final Map<String, String> TABLE_OPTIONS = Map.of(
            "connector", "clickhouse",
            "url", "http://localhost:8123",
            "username", "default",
            "sink.max-retries", "3");

    private static final ObjectPath EVENTS = new ObjectPath("analytics", "events");

    private static final DynamicTableSinkFactory NO_SINK =
            new StubSinkFactory(new ValidationException("no sink is created in this test"));

    /** What the sink's schema resolution says of a SMALLINT derived for a UInt8 column under strict mapping. */
    private static final String STRICT_REJECTION =
            "Column 'small': Flink type SMALLINT NOT NULL cannot be written to ClickHouse column 'small UInt8' — "
            + "values outside the UInt8 range 0..255 can only be caught per record, which "
            + "'sink.strict-numeric-mapping' forbids.";

    private static final Map<String, String> STRICT = Map.of("sink.strict-numeric-mapping", "true");

    /** {@code default} is empty; {@code analytics} holds {@code events} and a table whose name needs quoting. */
    private static FakeClickHouse clickHouse() {
        FakeClickHouse clickHouse = new FakeClickHouse();
        clickHouse.database("default", "");
        clickHouse.database("analytics", "product events");
        clickHouse.table("analytics", "events", "id Int64, name Nullable(String), tags Array(String)");
        clickHouse.table("analytics", "daily-rollup", "id Int64");
        return clickHouse;
    }

    private static ClickHouseCatalog catalog(FakeClickHouse clickHouse) {
        return new ClickHouseCatalog("ch", "default", false, TABLE_OPTIONS, clickHouse, NO_SINK);
    }

    @Test
    void listsTheDatabasesAndTablesClickHouseReports() throws Exception {
        ClickHouseCatalog catalog = catalog(clickHouse());

        assertEquals(List.of("default", "analytics"), catalog.listDatabases());
        assertEquals(List.of("events", "daily-rollup"), catalog.listTables("analytics"));
        assertEquals(List.of(), catalog.listTables("default"));
        assertTrue(catalog.databaseExists("analytics"));
        assertFalse(catalog.databaseExists("nope"));
        assertTrue(catalog.tableExists(EVENTS));
        assertFalse(catalog.tableExists(new ObjectPath("analytics", "nope")));
        assertFalse(catalog.tableExists(new ObjectPath("nope", "events")));
    }

    /** Tables in the answer already show that the database exists. */
    @Test
    void listingTablesAsksOnceUnlessTheAnswerIsEmpty() throws Exception {
        FakeClickHouse clickHouse = clickHouse();
        ClickHouseCatalog catalog = catalog(clickHouse);

        catalog.listTables("analytics");
        assertEquals(1, clickHouse.queries);

        catalog.listTables("default");
        assertEquals(3, clickHouse.queries);
    }

    @Test
    void anUnknownDatabaseIsReportedAsMissing() {
        ClickHouseCatalog catalog = catalog(clickHouse());

        assertThrows(DatabaseNotExistException.class, () -> catalog.listTables("nope"));
        assertThrows(DatabaseNotExistException.class, () -> catalog.getDatabase("nope"));
    }

    @Test
    void aDatabaseCarriesItsClickHouseComment() throws Exception {
        assertEquals("product events", catalog(clickHouse()).getDatabase("analytics").getComment());
    }

    @Test
    void openRequiresTheDefaultDatabaseToExist() {
        FakeClickHouse clickHouse = clickHouse();
        catalog(clickHouse).open();

        ClickHouseCatalog misconfigured = new ClickHouseCatalog("ch", "staging", false, TABLE_OPTIONS, clickHouse, NO_SINK);
        ValidationException e = assertThrows(ValidationException.class, misconfigured::open);
        assertTrue(e.getMessage().contains("'staging'"), e.getMessage());
        assertTrue(e.getMessage().contains("'default-database'"), e.getMessage());
    }

    @Test
    void aTableComesWithItsDerivedSchemaAndThePreFilledSinkOptions() throws Exception {
        CatalogBaseTable table = catalog(clickHouse()).getTable(EVENTS);

        assertEquals(CatalogBaseTable.TableKind.TABLE, table.getTableKind());
        assertEquals(Schema.newBuilder()
                        .column("id", DataTypes.BIGINT().notNull())
                        .column("name", DataTypes.STRING())
                        .column("tags", DataTypes.ARRAY(DataTypes.STRING().notNull()).notNull())
                        .build(),
                table.getUnresolvedSchema());

        Map<String, String> expected = new LinkedHashMap<>(TABLE_OPTIONS);
        expected.put("database", "analytics");
        expected.put("table", "events");
        assertEquals(expected, table.getOptions());
    }

    @Test
    void theTableIsDescribedByItsDatabaseAndName() throws Exception {
        FakeClickHouse clickHouse = clickHouse();

        catalog(clickHouse).getTable(EVENTS);

        assertEquals(List.of(EVENTS), clickHouse.described);
    }

    /** Nothing is cached, so an ALTER in ClickHouse shows on the next call. */
    @Test
    void everyGetTableReadsTheCurrentSchema() throws Exception {
        FakeClickHouse clickHouse = clickHouse();
        ClickHouseCatalog catalog = catalog(clickHouse);
        CatalogBaseTable before = catalog.getTable(EVENTS);

        clickHouse.table("analytics", "events", "id Int64");

        assertNotEquals(before, catalog.getTable(EVENTS));
        assertEquals(Schema.newBuilder().column("id", DataTypes.BIGINT().notNull()).build(),
                catalog.getTable(EVENTS).getUnresolvedSchema());
    }

    /** The planner applies OPTIONS hints through copy(Map). */
    @Test
    void aCopyWithNewOptionsKeepsTheSchema() throws Exception {
        CatalogTable table = (CatalogTable) catalog(clickHouse()).getTable(EVENTS);

        CatalogTable hinted = table.copy(Map.of("connector", "clickhouse", "sink.max-retries", "0"));

        assertEquals(table.getUnresolvedSchema(), hinted.getUnresolvedSchema());
        assertEquals(Map.of("connector", "clickhouse", "sink.max-retries", "0"), hinted.getOptions());
        assertEquals(table, table.copy(table.getOptions()));
        assertEquals(table, table.copy());
    }

    @Test
    void aMissingTableOrDatabaseIsReportedAsTableNotExist() {
        ClickHouseCatalog catalog = catalog(clickHouse());

        assertThrows(TableNotExistException.class, () -> catalog.getTable(new ObjectPath("analytics", "nope")));
        assertThrows(TableNotExistException.class, () -> catalog.getTable(new ObjectPath("nope", "events")));
    }

    /** Absence is read from system.tables, not from how the DESCRIBE failure is worded or wrapped. */
    @Test
    void aTableThatIsNotListedIsMissingWhateverItsDescribeFailureCarries() {
        FakeClickHouse clickHouse = clickHouse();
        clickHouse.describeFailure = new ValidationException("Could not read the schema of ClickHouse table");

        TableNotExistException e = assertThrows(TableNotExistException.class,
                () -> catalog(clickHouse).getTable(new ObjectPath("analytics", "nope")));
        assertSame(clickHouse.describeFailure, e.getCause());
    }

    /** Thrown from getTable, it would fail statements that never use the table; the INSERT that does shows it. */
    @Test
    void theDescribeFailureOfAListedTableIsShownByTheSink() throws Exception {
        FakeClickHouse clickHouse = clickHouse();
        clickHouse.describeFailure = new ValidationException("Unknown aggregate function: 1");
        ClickHouseCatalog catalog = catalog(clickHouse);

        assertEquals(List.of("id", "name", "tags"), columnNames(catalog.getTable(EVENTS)));
        assertInsertRefused(catalog, EVENTS, "Unknown aggregate function: 1");
        // The column client-v2 failed on is named only in the causes.
        CatalogTable table = (CatalogTable) catalog.getTable(EVENTS);
        assertSame(clickHouse.describeFailure,
                assertThrows(ValidationException.class, () -> createSink(catalog, EVENTS, table)).getCause());
    }

    /** An outage fails both reads, and must not turn the table into a missing one. */
    @Test
    void aListingThatFailsTooLeavesTheDescribeFailure() {
        FakeClickHouse clickHouse = clickHouse();
        clickHouse.describeFailure = new ValidationException("Could not read the schema of ClickHouse table");
        clickHouse.queryFailure = new CatalogException("Could not read the metadata of ClickHouse");

        ValidationException e = assertThrows(ValidationException.class, () -> catalog(clickHouse).getTable(EVENTS));
        assertSame(clickHouse.describeFailure, e);
        assertSame(clickHouse.queryFailure, e.getSuppressed()[0]);
    }

    /** The planner asks for names like default_catalog as tables, and a user granted single tables is denied those. */
    @Test
    void aDeniedTableTheUserCannotSeeIsReportedAsMissing() throws Exception {
        FakeClickHouse clickHouse = clickHouse();
        clickHouse.describeFailure = describeFailure(497, "Not enough privileges");
        ClickHouseCatalog catalog = catalog(clickHouse);

        assertThrows(TableNotExistException.class,
                () -> catalog.getTable(new ObjectPath("analytics", "default_catalog")));
        // system.tables lists events, so the table exists and the denial is the error to show.
        assertInsertRefused(catalog, EVENTS, clickHouse.describeFailure.getMessage());
    }

    /** client-v2 would splice the name unquoted into the DESCRIBE, where 'a.b' reads table b of database a. */
    @Test
    void aTableNameNeedingQuotesIsRefusedAsASinkWithoutBeingDescribed() throws Exception {
        FakeClickHouse clickHouse = clickHouse();
        ClickHouseCatalog catalog = catalog(clickHouse);
        ObjectPath dashed = new ObjectPath("analytics", "daily-rollup");

        assertEquals(List.of("id"), columnNames(catalog.getTable(dashed)));
        assertInsertRefused(catalog, dashed, "analytics.daily-rollup", "needs quoting");
        assertThrows(TableNotExistException.class, () -> catalog.getTable(new ObjectPath("analytics", "no-such")));
        assertEquals(List.of(), clickHouse.described);
    }

    @Test
    void aColumnTheSinkCannotWriteFailsTheSinkAndNotGetTable() throws Exception {
        FakeClickHouse clickHouse = clickHouse();
        clickHouse.table("analytics", "events", "id Int64, status Enum8('new' = 1, 'done' = 2)");

        ClickHouseCatalog catalog = catalog(clickHouse);

        Schema schema = catalog.getTable(EVENTS).getUnresolvedSchema();
        assertEquals(List.of("id", "status"), columnNames(catalog.getTable(EVENTS)));
        assertEquals(Optional.empty(), schema.getColumns().get(0).getComment());
        assertTrue(schema.getColumns().get(1).getComment().orElseThrow().contains("see issue #43"), schema.toString());
        assertInsertRefused(catalog, EVENTS, "'status Enum8('new' = 1, 'done' = 2)'", "analytics.events");
    }

    private static List<String> columnNames(CatalogBaseTable table) {
        return table.getUnresolvedSchema().getColumns().stream()
                .map(Schema.UnresolvedColumn::getName).collect(Collectors.toList());
    }

    /** Through copy(Map) too, as an OPTIONS hint must not make the table pass. */
    private static void assertInsertRefused(ClickHouseCatalog catalog, ObjectPath path, String... needles) throws Exception {
        CatalogTable table = (CatalogTable) catalog.getTable(path);
        for (CatalogTable planned : List.of(table, table.copy(TABLE_OPTIONS))) {
            ValidationException e = assertThrows(ValidationException.class, () -> createSink(catalog, path, planned));
            for (String needle : needles) {
                assertTrue(e.getMessage().contains(needle), e.getMessage());
            }
        }
    }

    @Test
    void exactNumbersDerivesNumbersAsText() throws Exception {
        FakeClickHouse clickHouse = clickHouse();
        clickHouse.table("analytics", "events", "id Int64, amount Nullable(Decimal(10, 2)), small UInt8");

        CatalogBaseTable table = new ClickHouseCatalog("ch", "default", true, TABLE_OPTIONS, clickHouse, NO_SINK).getTable(EVENTS);

        assertEquals(Schema.newBuilder()
                .column("id", DataTypes.BIGINT().notNull())
                .column("amount", DataTypes.STRING())
                .column("small", DataTypes.STRING().notNull())
                .build(), table.getUnresolvedSchema());
    }

    /** The user declared no Flink type to change, so the rejection names the options they can. */
    @Test
    void aStrictMappingRejectionNamesWhatACatalogUserCanChange() {
        ValidationException rejection = new ValidationException(STRICT_REJECTION);

        ValidationException e = assertThrows(ValidationException.class, () -> createSink(STRICT, rejection));

        assertTrue(e.getMessage().startsWith(STRICT_REJECTION), e.getMessage());
        assertTrue(e.getMessage().contains("set 'exact-numbers' = 'true' on the catalog"), e.getMessage());
        assertTrue(e.getMessage().contains("turn 'sink.strict-numeric-mapping' off"), e.getMessage());
        assertSame(rejection, e.getCause());
    }

    @Test
    void anyOtherSinkFailureIsPassedOn() {
        ValidationException failure = new ValidationException("Could not read the schema of ClickHouse table");

        assertSame(failure, assertThrows(ValidationException.class, () -> createSink(STRICT, failure)));
    }

    /** Flink's unsupported-option error lists every supported key, the strict option's among them. */
    @Test
    void anOptionErrorThatListsTheStrictOptionIsPassedOn() {
        ValidationException failure = new ValidationException("Unsupported options found for 'clickhouse'.\n\n"
                + "Unsupported options:\n\nsink.buffer-flush.max-row\n\n"
                + "Supported options:\n\nconnector\nsink.strict-numeric-mapping\nurl");

        assertSame(failure, assertThrows(ValidationException.class, () -> createSink(STRICT, failure)));
    }

    /** The planner hands the factory the catalog's table with the statement's OPTIONS hint merged in. */
    private static void createSink(Map<String, String> hint, ValidationException sinkFailure) throws Exception {
        ClickHouseCatalog catalog =
                new ClickHouseCatalog("ch", "default", false, TABLE_OPTIONS, clickHouse(), new StubSinkFactory(sinkFailure));
        CatalogTable table = (CatalogTable) catalog.getTable(EVENTS);
        Map<String, String> hinted = new HashMap<>(table.getOptions());
        hinted.putAll(hint);
        createSink(catalog, EVENTS, table.copy(hinted));
    }

    private static void createSink(ClickHouseCatalog catalog, ObjectPath path, CatalogTable table) {
        ResolvedCatalogTable resolved = new ResolvedCatalogTable(table,
                ResolvedSchema.of(Column.physical("id", DataTypes.BIGINT().notNull())));

        DynamicTableSinkFactory factory = (DynamicTableSinkFactory) catalog.getFactory().get();
        factory.createDynamicTableSink(new FactoryUtil.DefaultDynamicTableContext(
                ObjectIdentifier.of("ch", path.getDatabaseName(), path.getObjectName()), resolved, Map.of(), new Configuration(),
                ClickHouseCatalogTest.class.getClassLoader(), false));
    }

    /** The planner asks these while resolving any statement, so they must answer rather than fail. */
    @Test
    void thereAreNoViewsFunctionsPartitionsOrStatistics() throws Exception {
        ClickHouseCatalog catalog = catalog(clickHouse());
        ObjectPath function = new ObjectPath("analytics", "my_udf");

        assertEquals(List.of(), catalog.listViews("analytics"));
        assertEquals(List.of(), catalog.listFunctions("analytics"));
        assertFalse(catalog.functionExists(function));
        assertThrows(FunctionNotExistException.class, () -> catalog.getFunction(function));
        assertFalse(catalog.partitionExists(EVENTS, null));
        assertThrows(PartitionNotExistException.class, () -> catalog.getPartition(EVENTS, null));
        assertSame(CatalogTableStatistics.UNKNOWN, catalog.getTableStatistics(EVENTS));
        assertSame(CatalogColumnStatistics.UNKNOWN, catalog.getTableColumnStatistics(EVENTS));
    }

    /** An empty list would let SHOW PARTITIONS answer for a mistyped table name. */
    @Test
    void listingPartitionsReportsTheTableAsMissingOrNotPartitioned() {
        ClickHouseCatalog catalog = catalog(clickHouse());
        ObjectPath missing = new ObjectPath("analytics", "nope");

        assertThrows(TableNotPartitionedException.class, () -> catalog.listPartitions(EVENTS));
        assertThrows(TableNotPartitionedException.class, () -> catalog.listPartitions(EVENTS, null));
        assertThrows(TableNotPartitionedException.class, () -> catalog.listPartitionsByFilter(EVENTS, List.of()));
        assertThrows(TableNotExistException.class, () -> catalog.listPartitions(missing));
        assertThrows(TableNotExistException.class, () -> catalog.listPartitions(missing, null));
        assertThrows(TableNotExistException.class, () -> catalog.listPartitionsByFilter(missing, List.of()));
    }

    @Test
    void everyMutationIsRefusedAsReadOnly() {
        ClickHouseCatalog catalog = catalog(clickHouse());
        List<Executable> mutations = List.of(
                () -> catalog.createDatabase("d", null, false),
                () -> catalog.dropDatabase("analytics", false, true),
                () -> catalog.alterDatabase("analytics", null, false),
                () -> catalog.createTable(EVENTS, null, true),
                () -> catalog.dropTable(EVENTS, true),
                () -> catalog.renameTable(EVENTS, "renamed", false),
                () -> catalog.alterTable(EVENTS, null, false),
                () -> catalog.createPartition(EVENTS, null, null, false),
                () -> catalog.dropPartition(EVENTS, null, false),
                () -> catalog.alterPartition(EVENTS, null, null, false),
                () -> catalog.createFunction(EVENTS, null, false),
                () -> catalog.alterFunction(EVENTS, null, false),
                () -> catalog.dropFunction(EVENTS, false),
                () -> catalog.alterTableStatistics(EVENTS, null, false),
                () -> catalog.alterTableColumnStatistics(EVENTS, null, false),
                () -> catalog.alterPartitionStatistics(EVENTS, null, null, false),
                () -> catalog.alterPartitionColumnStatistics(EVENTS, null, null, false));

        for (Executable mutation : mutations) {
            UnsupportedOperationException e = assertThrows(UnsupportedOperationException.class, mutation);
            assertTrue(e.getMessage().contains("catalog 'ch' is read-only"), e.getMessage());
        }
    }

    /** What the sink factory's introspection throws: client-v2's constant wrapper over the server's answer. */
    private static ValidationException describeFailure(int serverCode, String serverMessage) {
        return new ValidationException("Could not read the schema of ClickHouse table",
                new ClientException("Failed to get table schema",
                        new ServerException(serverCode, serverMessage, 404, "")));
    }

    /** Stands in for the connector's sink factory, which lives in the version modules; without a failure it accepts. */
    private static final class StubSinkFactory implements DynamicTableSinkFactory {

        private final ValidationException failure;

        private StubSinkFactory(ValidationException failure) {
            this.failure = failure;
        }

        @Override
        public String factoryIdentifier() {
            return "clickhouse";
        }

        @Override
        public Set<ConfigOption<?>> requiredOptions() {
            return Set.of();
        }

        @Override
        public Set<ConfigOption<?>> optionalOptions() {
            return Set.of();
        }

        @Override
        public DynamicTableSink createDynamicTableSink(Context context) {
            if (failure != null) {
                throw failure;
            }
            return null;
        }
    }

    /** Answers the catalog's queries by the system table they read and the parameters they bind. */
    private static final class FakeClickHouse implements CatalogMetadataClient {

        private final Map<String, String> databaseComments = new LinkedHashMap<>();
        private final Map<String, Map<String, String>> tables = new LinkedHashMap<>();
        private final List<ObjectPath> described = new ArrayList<>();
        private ValidationException describeFailure;
        private CatalogException queryFailure;
        private int queries;

        void database(String name, String comment) {
            databaseComments.put(name, comment);
            tables.put(name, new LinkedHashMap<>());
        }

        void table(String database, String name, String columns) {
            tables.get(database).put(name, columns);
        }

        @Override
        public List<String> queryColumn(String sql, Map<String, Object> parameters) {
            queries++;
            if (queryFailure != null) {
                throw queryFailure;
            }
            Object database = parameters.get("database");
            if (sql.contains("system.databases")) {
                if (database == null) {
                    return new ArrayList<>(databaseComments.keySet());
                }
                return databaseComments.containsKey(database) ? List.of(databaseComments.get(database)) : List.of();
            }
            Map<String, String> inDatabase = tables.getOrDefault(database, Map.of());
            Object table = parameters.get("table");
            if (table == null) {
                return new ArrayList<>(inDatabase.keySet());
            }
            if (sql.contains("system.columns")) {
                return ClickHouseColumn.parse(inDatabase.get(table)).stream()
                        .map(ClickHouseColumn::getColumnName).collect(Collectors.toList());
            }
            return inDatabase.containsKey(table) ? List.of(table.toString()) : List.of();
        }

        @Override
        public TableSchema describe(String database, String table) {
            described.add(new ObjectPath(database, table));
            if (describeFailure != null) {
                throw describeFailure;
            }
            if (!tables.containsKey(database)) {
                throw describeFailure(81, "Database " + database + " does not exist");
            }
            String columns = tables.get(database).get(table);
            if (columns == null) {
                throw describeFailure(ServerException.TABLE_NOT_FOUND, "Table " + database + "." + table + " does not exist");
            }
            return new TableSchema(ClickHouseColumn.parse(columns));
        }
    }
}

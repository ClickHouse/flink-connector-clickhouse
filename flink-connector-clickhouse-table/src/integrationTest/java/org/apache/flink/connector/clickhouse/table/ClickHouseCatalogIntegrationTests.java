package org.apache.flink.connector.clickhouse.table;

import com.clickhouse.client.api.query.GenericRecord;

import org.apache.flink.connector.test.embedded.clickhouse.ClickHouseServerForTests;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.util.ExceptionUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

/** The catalog against a real ClickHouse: browse it, then insert with no per-table DDL. */
public class ClickHouseCatalogIntegrationTests {

    @BeforeAll
    public static void setUp() throws Exception {
        ClickHouseServerForTests.setUp();
    }

    @AfterAll
    public static void tearDown() {
        ClickHouseServerForTests.tearDown();
    }

    /** A session with the catalog registered as {@code ch}, its default database the test database. */
    private static TableEnvironment environmentWithCatalog(String... extraOptions) {
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        env.executeSql(createCatalog(ClickHouseServerForTests.getURL(), ClickHouseServerForTests.getPassword(),
                ClickHouseServerForTests.getDatabase(), extraOptions));
        return env;
    }

    private static String createCatalog(String url, String password, String defaultDatabase, String... extraOptions) {
        StringBuilder ddl = new StringBuilder(String.format(
                "CREATE CATALOG ch WITH ('type' = 'clickhouse', 'url' = '%s', 'username' = '%s', "
                        + "'password' = '%s', 'default-database' = '%s'",
                url, ClickHouseServerForTests.getUsername(), password, defaultDatabase));
        for (String option : extraOptions) {
            ddl.append(", ").append(option);
        }
        return ddl.append(")").toString();
    }

    /** {@code ch.`<test database>`.<table>}; the database is quoted because {@code default} is a keyword. */
    private static String inCatalog(String table) {
        return "ch.`" + ClickHouseServerForTests.getDatabase() + "`." + table;
    }

    private static void createTable(String table, String columns) throws Exception {
        ClickHouseServerForTests.executeSql(String.format(
                "CREATE TABLE `%s`.`%s` (%s) ENGINE = MergeTree() ORDER BY id",
                ClickHouseServerForTests.getDatabase(), table, columns));
    }

    /** On Cloud the replica answering may not have the acknowledged insert yet, so poll there. */
    private static List<GenericRecord> readBack(String columns, String database, String table, int expectedRows)
            throws Exception {
        int attempts = ClickHouseServerForTests.isCloud() ? 30 : 1;
        List<GenericRecord> rows = ClickHouseServerForTests.extractData(columns, database, table, "id");
        for (int i = 1; i < attempts && rows.size() != expectedRows; i++) {
            Thread.sleep(1000);
            rows = ClickHouseServerForTests.extractData(columns, database, table, "id");
        }
        return rows;
    }

    private static List<GenericRecord> readBack(String columns, String table, int expectedRows) throws Exception {
        return readBack(columns, ClickHouseServerForTests.getDatabase(), table, expectedRows);
    }

    /** Asserts the call fails with every needle somewhere in the exception chain. */
    private static void assertFailsWith(Executable call, String... needles) {
        Exception e = Assertions.assertThrows(Exception.class, call);
        for (String needle : needles) {
            Assertions.assertTrue(ExceptionUtils.findThrowableWithMessage(e, needle).isPresent(),
                    "Expected '" + needle + "' in: " + ExceptionUtils.stringifyException(e));
        }
    }

    private static List<String> columnsOf(TableEnvironment env, String tablePath) {
        ResolvedSchema schema = env.from(tablePath).getResolvedSchema();
        return schema.getColumns().stream()
                .map(column -> column.getName() + " " + column.getDataType().getLogicalType().asSummaryString())
                .collect(Collectors.toList());
    }

    @Test
    void theCatalogShowsTheDatabasesAndTablesOfClickHouse() throws Exception {
        createTable("catalog_listed_a", "id Int64");
        createTable("catalog_listed_b", "id Int64");

        TableEnvironment env = environmentWithCatalog();
        env.useCatalog("ch");

        Assertions.assertEquals(ClickHouseServerForTests.getDatabase(), env.getCurrentDatabase());
        List<String> databases = Arrays.asList(env.listDatabases());
        Assertions.assertTrue(databases.contains(ClickHouseServerForTests.getDatabase()), databases.toString());
        Assertions.assertTrue(databases.contains("system"), databases.toString());
        List<String> tables = Arrays.asList(env.listTables());
        Assertions.assertTrue(tables.containsAll(List.of("catalog_listed_a", "catalog_listed_b")), tables.toString());

        // A table created in ClickHouse afterwards shows without re-creating the catalog.
        createTable("catalog_listed_later", "id Int64");
        Assertions.assertTrue(Arrays.asList(env.listTables()).contains("catalog_listed_later"));
    }

    /** The schema is derived and the sink options are pre-filled, so the INSERT needs nothing declared. */
    @Test
    void insertThroughTheCatalogNeedsNoTableDdl() throws Exception {
        String table = "catalog_events";
        createTable(table,
                "id Int64, name String, amount Decimal(18, 4), created_at DateTime64(3), "
                        + "seen_at DateTime64(3, 'UTC'), uid UUID, event_day Date, is_active Bool, score Float64, "
                        + "tags Array(String), props Map(String, String), category LowCardinality(String), "
                        + "code FixedString(4), note Nullable(String), small UInt8, big UInt64, "
                        + "pair Tuple(a Int32, b String), counts Array(Nullable(Int32))");

        TableEnvironment env = environmentWithCatalog();
        // A TIMESTAMP literal is a wall clock in the session's zone.
        env.getConfig().set("table.local-time-zone", "UTC");

        Assertions.assertEquals(List.of(
                        "id BIGINT NOT NULL",
                        "name STRING NOT NULL",
                        "amount DECIMAL(18, 4) NOT NULL",
                        "created_at TIMESTAMP_LTZ(3) NOT NULL",
                        "seen_at TIMESTAMP_LTZ(3) NOT NULL",
                        "uid STRING NOT NULL",
                        "event_day DATE NOT NULL",
                        "is_active BOOLEAN NOT NULL",
                        "score DOUBLE NOT NULL",
                        "tags ARRAY<STRING NOT NULL> NOT NULL",
                        "props MAP<STRING, STRING NOT NULL> NOT NULL",
                        "category STRING NOT NULL",
                        "code STRING NOT NULL",
                        "note STRING",
                        "small SMALLINT NOT NULL",
                        "big DECIMAL(20, 0) NOT NULL",
                        "pair ROW<`a` INT NOT NULL, `b` STRING NOT NULL> NOT NULL",
                        "counts ARRAY<INT> NOT NULL"),
                columnsOf(env, inCatalog(table)));

        long seenAt = Instant.parse("2026-01-02T03:04:05.678Z").toEpochMilli();
        env.executeSql("INSERT INTO " + inCatalog(table) + " VALUES "
                + "(1, 'alice', CAST(12.5 AS DECIMAL(18, 4)), TIMESTAMP '2026-01-02 03:04:05.678', "
                + "TO_TIMESTAMP_LTZ(" + seenAt + ", 3), 'f47ac10b-58cc-4372-a567-0e02b2c3d479', "
                + "DATE '2026-01-02', true, 99.25, ARRAY['a', 'b'], MAP['k1', 'v1'], 'gold', 'AB12', "
                + "CAST(NULL AS STRING), CAST(255 AS SMALLINT), CAST('18446744073709551615' AS DECIMAL(20, 0)), "
                + "ROW(7, 'seven'), ARRAY[1, CAST(NULL AS INT)])").await();

        List<GenericRecord> rows = readBack(
                "id, name, amount, toString(created_at) AS created_at_s, toString(seen_at) AS seen_at_s, "
                        + "toString(uid) AS uid_s, toString(event_day) AS day_s, is_active, score, "
                        + "toString(tags) AS tags_s, toString(props) AS props_s, category, toString(code) AS code_s, "
                        + "isNull(note) AS note_is_null, toString(small) AS small_s, toString(big) AS big_s, "
                        + "toString(pair) AS pair_s, toString(counts) AS counts_s",
                table, 1);

        Assertions.assertEquals(1, rows.size());
        GenericRecord row = rows.get(0);
        Assertions.assertEquals(1L, row.getLong("id"));
        Assertions.assertEquals("alice", row.getString("name"));
        Assertions.assertEquals(0, new BigDecimal("12.5").compareTo(row.getBigDecimal("amount")));
        Assertions.assertEquals("2026-01-02 03:04:05.678", row.getString("created_at_s"));
        Assertions.assertEquals("2026-01-02 03:04:05.678", row.getString("seen_at_s"));
        Assertions.assertEquals("f47ac10b-58cc-4372-a567-0e02b2c3d479", row.getString("uid_s"));
        Assertions.assertEquals("2026-01-02", row.getString("day_s"));
        Assertions.assertTrue(row.getBoolean("is_active"));
        Assertions.assertEquals(99.25, row.getDouble("score"));
        Assertions.assertEquals("['a','b']", row.getString("tags_s"));
        Assertions.assertEquals("{'k1':'v1'}", row.getString("props_s"));
        Assertions.assertEquals("gold", row.getString("category"));
        Assertions.assertEquals("AB12", row.getString("code_s"));
        Assertions.assertTrue(row.getBoolean("note_is_null"));
        Assertions.assertEquals("255", row.getString("small_s"));
        Assertions.assertEquals("18446744073709551615", row.getString("big_s"));
        Assertions.assertEquals("(7,'seven')", row.getString("pair_s"));
        Assertions.assertEquals("[1,NULL]", row.getString("counts_s"));
    }

    /** The everyday shape: a query over a source whose columns are nullable, as Flink DDL makes them. */
    @Test
    void aQueryOverANullableSourceInsertsIntoTheDefaultDatabase() throws Exception {
        String table = "catalog_from_source";
        createTable(table, "id Int64, name String");

        TableEnvironment env = environmentWithCatalog();
        env.executeSql("CREATE TEMPORARY TABLE numbers (id BIGINT, name STRING) WITH ("
                + "'connector' = 'datagen', 'number-of-rows' = '5', 'fields.id.kind' = 'sequence', "
                + "'fields.id.start' = '1', 'fields.id.end' = '5', 'fields.name.length' = '4')");
        env.executeSql("USE CATALOG ch");

        // With ch current, the planner also asks the catalog for the function before finding the built-in.
        env.executeSql("INSERT INTO " + table
                + " SELECT id, UPPER(name) FROM default_catalog.default_database.numbers").await();

        List<GenericRecord> rows = readBack("id, name", table, 5);
        Assertions.assertEquals(List.of(1L, 2L, 3L, 4L, 5L),
                rows.stream().map(r -> r.getLong("id")).collect(Collectors.toList()));
        String name = rows.get(0).getString("name");
        Assertions.assertEquals(4, name.length());
        Assertions.assertEquals(name.toUpperCase(Locale.ROOT), name);
    }

    /** No insert can carry these columns, so the schema leaves them out and the server fills them. */
    @Test
    void serverComputedColumnsAreLeftOutAndStillFilledByTheServer() throws Exception {
        String table = "catalog_computed";
        createTable(table,
                "id Int64, src String, label String DEFAULT 'none', parsed Int32 MATERIALIZED toInt32(src), "
                        + "doubled Int64 ALIAS id * 2, hint String EPHEMERAL");

        TableEnvironment env = environmentWithCatalog();

        Assertions.assertEquals(List.of("id BIGINT NOT NULL", "src STRING NOT NULL", "label STRING NOT NULL"),
                columnsOf(env, inCatalog(table)));
        env.executeSql("INSERT INTO " + inCatalog(table) + " VALUES (21, '42', 'given')").await();

        List<GenericRecord> rows = readBack("id, label, parsed, doubled", table, 1);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals("given", rows.get(0).getString("label"));
        Assertions.assertEquals(42, rows.get(0).getInteger("parsed"));
        Assertions.assertEquals(42L, rows.get(0).getLong("doubled"));
    }

    /** The settings stand in for a user profile's: each would make DESCRIBE return rows that are not insertable columns. */
    @Test
    void describeSettingsOfTheUserDoNotChangeTheDerivedColumns() throws Exception {
        String table = "catalog_describe_settings";
        createTable(table, "id Int64, pair Tuple(a Int32, b String), parsed Int64 MATERIALIZED id * 2");

        TableEnvironment env = environmentWithCatalog(
                "'clickhouse.server.describe_include_virtual_columns' = '1'",
                "'clickhouse.server.describe_include_subcolumns' = '1'",
                "'clickhouse.server.describe_compact_output' = '1'");

        Assertions.assertEquals(
                List.of("id BIGINT NOT NULL", "pair ROW<`a` INT NOT NULL, `b` STRING NOT NULL> NOT NULL"),
                columnsOf(env, inCatalog(table)));
        env.executeSql("INSERT INTO " + inCatalog(table) + " VALUES (7, ROW(1, 'x'))").await();

        List<GenericRecord> rows = readBack("id, parsed", table, 1);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals(14L, rows.get(0).getLong("parsed"));
    }

    /** One unwritable column fails the table; the hand-declared table stays the way around it. */
    @Test
    void aColumnTheSinkCannotWriteFailsTheTableNamingIt() throws Exception {
        String table = "catalog_enum";
        createTable(table, "id Int64, status Enum8('new' = 1, 'done' = 2) DEFAULT 'new'");

        TableEnvironment env = environmentWithCatalog();

        Assertions.assertEquals(List.of("id BIGINT NOT NULL", "status STRING"), columnsOf(env, inCatalog(table)));
        String described = env.executeSql("DESCRIBE " + inCatalog(table)).getResolvedSchema().getColumnNames().toString();
        Assertions.assertTrue(described.contains("comment"), described);
        for (String insert : List.of(" VALUES (1, 'new')", " (id) VALUES (1)", " (id, status) VALUES (1, 'new')")) {
            assertFailsWith(() -> env.executeSql("INSERT INTO " + inCatalog(table) + insert),
                    "'status Enum8('new' = 1, 'done' = 2)'", table, "see issue #43", "CREATE TEMPORARY TABLE");
        }

        env.executeSql(String.format(
                "CREATE TEMPORARY TABLE enum_by_hand (id BIGINT NOT NULL) WITH ('connector' = 'clickhouse', "
                        + "'url' = '%s', 'username' = '%s', 'password' = '%s', 'database' = '%s', 'table' = '%s')",
                ClickHouseServerForTests.getURL(), ClickHouseServerForTests.getUsername(),
                ClickHouseServerForTests.getPassword(), ClickHouseServerForTests.getDatabase(), table));
        env.executeSql("INSERT INTO enum_by_hand VALUES (1)").await();

        List<GenericRecord> rows = readBack("id, toString(status) AS status_s", table, 1);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals("new", rows.get(0).getString("status_s"));
    }

    @Test
    void everyMutationIsRefusedAndClickHouseIsLeftAlone() throws Exception {
        String table = "catalog_read_only";
        createTable(table, "id Int64");
        TableEnvironment env = environmentWithCatalog();

        assertFailsWith(() -> env.executeSql("CREATE TABLE " + inCatalog("catalog_made_in_flink")
                + " (id BIGINT) WITH ('connector' = 'blackhole')"), "catalog 'ch' is read-only", "CREATE TABLE");
        assertFailsWith(() -> env.executeSql("DROP TABLE " + inCatalog(table)), "catalog 'ch' is read-only", "DROP TABLE");
        assertFailsWith(() -> env.executeSql("CREATE DATABASE ch.catalog_made_in_flink"),
                "catalog 'ch' is read-only", "CREATE DATABASE");

        env.useCatalog("ch");
        List<String> tables = Arrays.asList(env.listTables());
        Assertions.assertTrue(tables.contains(table), tables.toString());
        Assertions.assertFalse(tables.contains("catalog_made_in_flink"), tables.toString());
        Assertions.assertFalse(Arrays.asList(env.listDatabases()).contains("catalog_made_in_flink"));
    }

    @Test
    void aMissingTableIsReportedByThePlanner() {
        TableEnvironment env = environmentWithCatalog();

        // Flink's own wording: a DESCRIBE failure passed on would name the table too.
        assertFailsWith(() -> env.executeSql("INSERT INTO " + inCatalog("catalog_no_such_table") + " VALUES (1)"),
                "Cannot find table", "catalog_no_such_table");
        assertFailsWith(() -> env.executeSql("INSERT INTO ch.catalog_no_such_database.t VALUES (1)"),
                "Cannot find table", "catalog_no_such_database");
    }

    /** The server answers a user granted single tables "access denied" for any other name, a missing table's included. */
    @Test
    void aUserGrantedSingleTablesCanNameAnotherCatalog() throws Exception {
        if (ClickHouseServerForTests.isCloud()) {
            // A user would outlive a killed run there, where the cleanup job drops databases only.
            return;
        }
        String table = "catalog_granted";
        createTable(table, "id Int64, name String");
        String database = ClickHouseServerForTests.getDatabase();
        String user = "catalog_table_scoped";
        ClickHouseServerForTests.executeSql("CREATE USER OR REPLACE " + user + " IDENTIFIED BY 'scoped_password'");
        try {
            ClickHouseServerForTests.executeSql(
                    String.format("GRANT INSERT, SELECT ON `%s`.`%s` TO %s", database, table, user));
            TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
            env.executeSql("CREATE TEMPORARY VIEW src AS SELECT CAST(1 AS BIGINT) AS id, 'one' AS name");
            env.executeSql(String.format(
                    "CREATE CATALOG ch WITH ('type' = 'clickhouse', 'url' = '%s', 'username' = '%s', "
                            + "'password' = 'scoped_password', 'default-database' = '%s')",
                    ClickHouseServerForTests.getURL(), user, database));
            env.useCatalog("ch");

            // With ch current, the planner first asks it for a table named default_catalog.
            env.executeSql("INSERT INTO " + table + " SELECT id, name FROM default_catalog.default_database.src")
                    .await();
            assertFailsWith(() -> env.executeSql("INSERT INTO catalog_granted_typo VALUES (2, 'two')"),
                    "Cannot find table", "catalog_granted_typo");

            List<GenericRecord> rows = readBack("id, name", table, 1);
            Assertions.assertEquals(1, rows.size());
            Assertions.assertEquals("one", rows.get(0).getString("name"));
        } finally {
            ClickHouseServerForTests.executeSql("DROP USER IF EXISTS " + user);
        }
    }

    /** With ch current, the planner first asks it for a table named like the other catalog, usable or not. */
    @Test
    void anUnusableTableNamedLikeAnotherCatalogDoesNotBreakItsQueries() throws Exception {
        String table = "catalog_beside_unusable";
        createTable(table, "id Int64, name String");
        createTable("default_catalog", "id Int64, status Enum8('new' = 1)");
        createTable("other-catalog", "id Int64");
        // The server prints it as AggregateFunction(1, sumMap, ...), which client-v2 cannot parse.
        createTable("third_catalog", "id Int64, m AggregateFunction(sumMap, Array(UInt8), Array(UInt64))");
        try {
            TableEnvironment env = environmentWithCatalog();
            env.executeSql("CREATE CATALOG `other-catalog` WITH ('type' = 'generic_in_memory')");
            env.executeSql("CREATE TEMPORARY VIEW src AS SELECT CAST(1 AS BIGINT) AS id, 'one' AS name");
            env.executeSql("CREATE TEMPORARY VIEW `other-catalog`.`default`.src AS SELECT CAST(2 AS BIGINT) AS id, 'two' AS name");
            env.executeSql("CREATE CATALOG third_catalog WITH ('type' = 'generic_in_memory')");
            env.executeSql("CREATE TEMPORARY VIEW third_catalog.`default`.src AS SELECT CAST(3 AS BIGINT) AS id, 'three' AS name");
            env.useCatalog("ch");

            env.executeSql("INSERT INTO " + table + " SELECT id, name FROM default_catalog.default_database.src").await();
            env.executeSql("INSERT INTO " + table + " SELECT id, name FROM `other-catalog`.`default`.src").await();
            env.executeSql("INSERT INTO " + table + " SELECT id, name FROM third_catalog.`default`.src").await();
            assertFailsWith(() -> env.executeSql("INSERT INTO third_catalog (id) VALUES (1)"),
                    "Could not read the schema of ClickHouse table", "third_catalog", "Failed to parse column `m`");

            Assertions.assertEquals(List.of("one", "two", "three"), readBack("id, name", table, 3).stream()
                    .map(row -> row.getString("name")).collect(Collectors.toList()));
        } finally {
            for (String unusable : List.of("default_catalog", "other-catalog", "third_catalog")) {
                ClickHouseServerForTests.executeSql(String.format(
                        "DROP TABLE IF EXISTS `%s`.`%s`", ClickHouseServerForTests.getDatabase(), unusable));
            }
        }
    }

    /** CREATE CATALOG opens the catalog, which is where a connection that cannot work must surface. */
    @Test
    void createCatalogFailsOnAConnectionThatCannotWork() {
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        String url = ClickHouseServerForTests.getURL();
        String password = ClickHouseServerForTests.getPassword();
        String database = ClickHouseServerForTests.getDatabase();

        // Port 1 never listens.
        assertFailsWith(() -> env.executeSql(createCatalog("http://localhost:1", password, database)),
                "Could not read the metadata of ClickHouse at http://localhost:1", "Connection refused");
        assertFailsWith(() -> env.executeSql(createCatalog(url, password + "-wrong", database)),
                "Could not read the metadata of ClickHouse", "Authentication failed");
        assertFailsWith(() -> env.executeSql(createCatalog(url, password, "catalog_no_such_database")),
                "Default database 'catalog_no_such_database'", "'default-database'");
        Assertions.assertFalse(Arrays.asList(env.listCatalogs()).contains("ch"));
    }

    /** A sink option set on the catalog reaches every table, and an OPTIONS hint still overrides it per statement. */
    @Test
    void catalogSinkOptionsApplyToItsTablesAndOptionsHintsOverrideThem() throws Exception {
        String table = "catalog_strict";
        createTable(table, "id Int64, small UInt8");
        TableEnvironment env = environmentWithCatalog("'sink.strict-numeric-mapping' = 'true'");

        assertFailsWith(() -> env.executeSql("INSERT INTO " + inCatalog(table) + " VALUES (1, CAST(7 AS SMALLINT))"),
                "Column 'small'", "set 'exact-numbers' = 'true' on the catalog",
                "turn 'sink.strict-numeric-mapping' off");

        env.executeSql("INSERT INTO " + inCatalog(table)
                + " /*+ OPTIONS('sink.strict-numeric-mapping' = 'false') */ VALUES (1, CAST(7 AS SMALLINT))").await();

        List<GenericRecord> rows = readBack("id, toString(small) AS small_s", table, 1);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals("7", rows.get(0).getString("small_s"));
    }

    /** It shapes the derived types, so as a hint it would come too late; Flink refuses it there. */
    @Test
    void exactNumbersIsSetOnTheCatalogAndRefusedAsAHint() throws Exception {
        String table = "catalog_exact_option";
        createTable(table, "id Int64, small UInt8");
        TableEnvironment lenient = environmentWithCatalog();

        Exception hinted = Assertions.assertThrows(Exception.class, () -> lenient.executeSql("INSERT INTO "
                + inCatalog(table) + " /*+ OPTIONS('exact-numbers' = 'true') */ VALUES (1, CAST(7 AS SMALLINT))"));
        Assertions.assertTrue(ExceptionUtils.findThrowableWithMessage(hinted, "Unsupported options").isPresent(),
                ExceptionUtils.stringifyException(hinted));
        // Flink's error lists the strict option among the supported ones, and is no strict rejection.
        Assertions.assertFalse(ExceptionUtils.findThrowableWithMessage(hinted, "on the catalog").isPresent(),
                ExceptionUtils.stringifyException(hinted));

        // The derived text passes strict mapping too.
        TableEnvironment exact = environmentWithCatalog(
                "'exact-numbers' = 'true'", "'sink.strict-numeric-mapping' = 'true'");
        Assertions.assertEquals(List.of("id BIGINT NOT NULL", "small STRING NOT NULL"), columnsOf(exact, inCatalog(table)));
        exact.executeSql("INSERT INTO " + inCatalog(table) + " VALUES (1, CAST(7 AS STRING))").await();
        List<GenericRecord> rows = readBack("id, toString(small) AS small_s", table, 1);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals("7", rows.get(0).getString("small_s"));
    }

    /** Numbers Flink has no type for arrive as text, so every digit is stored and nothing is rounded or nulled. */
    @Test
    void numbersBeyondFlinksDecimalAreStoredExactlyOrFail() throws Exception {
        String table = "catalog_wide_numbers";
        createTable(table, "id Int64, amount Nullable(Decimal(76, 20)), i256 Int256, u256 UInt256, "
                + "amounts Array(Nullable(Decimal(76, 20))), by_number Map(UInt256, Decimal(76, 20)), "
                + "pair Tuple(a Int128, b Decimal(76, 20))");
        TableEnvironment env = environmentWithCatalog();
        Assertions.assertEquals(List.of(
                        "id BIGINT NOT NULL", "amount STRING", "i256 STRING NOT NULL", "u256 STRING NOT NULL",
                        "amounts ARRAY<STRING> NOT NULL", "by_number MAP<STRING, STRING NOT NULL> NOT NULL",
                        "pair ROW<`a` STRING NOT NULL, `b` STRING NOT NULL> NOT NULL"),
                columnsOf(env, inCatalog(table)));

        String amount = "9".repeat(56) + "." + "9".repeat(20);
        String i256 = BigInteger.ONE.shiftLeft(255).negate().toString();
        String u256 = BigInteger.ONE.shiftLeft(256).subtract(BigInteger.ONE).toString();
        String i128 = BigInteger.ONE.shiftLeft(127).negate().toString();
        String rest = String.format(", '%s', '%s', ARRAY['-%s', CAST(NULL AS STRING)], MAP['%s', '-%s'], ROW('%s', '%s'))",
                i256, u256, amount, u256, amount, i128, amount);
        env.executeSql("INSERT INTO " + inCatalog(table) + " VALUES (1, '" + amount + "'" + rest
                + ", (2, CAST(NULL AS STRING)" + rest
                // 33 integer digits: DECIMAL(38, 6), the closest Flink type, would have made this NULL.
                + ", (3, CAST(CAST('123456789012345678901234567890123' AS DECIMAL(38, 0)) AS STRING)" + rest).await();

        List<GenericRecord> rows = readBack("id, ifNull(toString(amount), 'null') AS amount_s, toString(i256) AS i256_s, "
                + "toString(u256) AS u256_s, toString(amounts) AS amounts_s, toString(by_number) AS by_number_s, "
                + "toString(pair) AS pair_s", table, 3);
        Assertions.assertEquals(List.of(amount, "null", "123456789012345678901234567890123"),
                rows.stream().map(row -> row.getString("amount_s")).collect(Collectors.toList()));
        for (GenericRecord row : rows) {
            Assertions.assertEquals(i256, row.getString("i256_s"));
            Assertions.assertEquals(u256, row.getString("u256_s"));
            Assertions.assertEquals("[-" + amount + ",NULL]", row.getString("amounts_s"));
            Assertions.assertEquals("{" + u256 + ":-" + amount + "}", row.getString("by_number_s"));
            Assertions.assertEquals("(" + i128 + "," + amount + ")", row.getString("pair_s"));
        }
    }

    /** Each value that an implicit cast to the column's DECIMAL would have nulled or rounded fails the job. */
    @Test
    void exactNumbersStoresNumbersExactlyOrFails() throws Exception {
        String table = "catalog_exact";
        createTable(table, "id Int64, amount Nullable(Decimal(10, 2)), big UInt64");
        TableEnvironment env = environmentWithCatalog("'exact-numbers' = 'true'");

        assertFailsWith(() -> insertExact(env, table, "CAST('123456789012.34' AS DECIMAL(20, 2))", "1"),
                "Column 'amount': value 123456789012.34 does not fit Decimal(10, 2) exactly");
        assertFailsWith(() -> insertExact(env, table, "CAST('1.2399' AS DECIMAL(10, 4))", "1"),
                "Column 'amount': value 1.2399 does not fit Decimal(10, 2) exactly");
        assertFailsWith(() -> insertExact(env, table, "1", "CAST('1.5' AS DECIMAL(20, 4))"),
                "Column 'big': value 1.5000 is not an integer");
        // An uncast number is refused by the planner instead of squeezed into the column's type.
        assertFailsWith(() -> env.executeSql("INSERT INTO " + inCatalog(table) + " VALUES (1, 1.5, '1')"),
                "Incompatible types for sink column 'amount'");
        Assertions.assertEquals(0, readBack("id", table, 0).size());

        insertExact(env, table, "CAST('99999999.9900' AS DECIMAL(20, 4))", "CAST('18446744073709551615' AS DECIMAL(20, 0))");
        insertExact(env, table, "CAST(NULL AS DECIMAL(10, 2))", "0");
        List<GenericRecord> rows = readBack(
                "id, ifNull(toString(amount), 'null') AS amount_s, toString(big) AS big_s", table, 2);
        Assertions.assertEquals(List.of("99999999.99/18446744073709551615", "null/0"), rows.stream()
                .map(row -> row.getString("amount_s") + "/" + row.getString("big_s")).sorted().collect(Collectors.toList()));
    }

    private static void insertExact(TableEnvironment env, String table, String amount, String big) throws Exception {
        env.executeSql(String.format("INSERT INTO %s VALUES (1, CAST(%s AS STRING), CAST(%s AS STRING))",
                inCatalog(table), amount, big)).await();
    }

    /** A column without a zone is an instant too, whatever the session's zone and {@code sink.timezone} are. */
    @Test
    void anInstantIsStoredUnshiftedWhateverTheSessionZone() throws Exception {
        String table = "catalog_instants";
        createTable(table, "id Int64, at DateTime64(3), at_s DateTime, zoned DateTime64(3, 'Asia/Tokyo')");
        long instant = Instant.parse("2026-01-15T12:00:00Z").toEpochMilli();

        String[] sessionZones = {"America/New_York", "Asia/Tokyo"};
        for (int i = 0; i < sessionZones.length; i++) {
            TableEnvironment env = environmentWithCatalog("'sink.timezone' = 'Europe/Berlin'");
            env.getConfig().set("table.local-time-zone", sessionZones[i]);
            String ltz = "TO_TIMESTAMP_LTZ(" + instant + ", 3)";
            env.executeSql(String.format("INSERT INTO %s VALUES (%d, %s, %s, %s)",
                    inCatalog(table), i, ltz, ltz, ltz)).await();
        }

        List<GenericRecord> rows = readBack("id, toString(toUnixTimestamp64Milli(at)) AS at_ms, "
                + "toString(toUnixTimestamp(at_s)) AS at_sec, toString(toUnixTimestamp64Milli(zoned)) AS zoned_ms", table, 2);
        Assertions.assertEquals(2, rows.size());
        for (GenericRecord row : rows) {
            Assertions.assertEquals(String.valueOf(instant), row.getString("at_ms"));
            Assertions.assertEquals(String.valueOf(instant / 1000), row.getString("at_sec"));
            Assertions.assertEquals(String.valueOf(instant), row.getString("zoned_ms"));
        }
    }

    /** Visible and writable, not readable: the connector has no table source. */
    @Test
    void selectThroughTheCatalogFailsForWantOfASource() throws Exception {
        String table = "catalog_no_source";
        createTable(table, "id Int64");
        TableEnvironment env = environmentWithCatalog();

        assertFailsWith(() -> env.executeSql("SELECT * FROM " + inCatalog(table)).await(),
                "can only be used as a sink");
    }

    /** The client cannot address such a table, so the catalog lists it and says why it cannot be used. */
    @Test
    void aTableNameNeedingQuotesIsListedButRefused() throws Exception {
        createTable("catalog-dashed", "id Int64");
        TableEnvironment env = environmentWithCatalog();

        Assertions.assertTrue(Arrays.asList(
                env.listTables("ch", ClickHouseServerForTests.getDatabase())).contains("catalog-dashed"));
        for (String insert : List.of(" VALUES (1)", " (id) VALUES (1)")) {
            assertFailsWith(() -> env.executeSql("INSERT INTO " + inCatalog("`catalog-dashed`") + insert),
                    "catalog-dashed", "needs quoting");
        }
    }

    /** A database name travels as a bound parameter or a request setting, never spliced into SQL. */
    @Test
    void aDatabaseNameNeedingQuotesWorksEndToEnd() throws Exception {
        String database = ClickHouseServerForTests.getDatabase() + "-o'neil";
        ClickHouseServerForTests.executeSql("CREATE DATABASE `" + database + "`");
        try {
            ClickHouseServerForTests.executeSql(
                    "CREATE TABLE `" + database + "`.`events` (id Int64, name String) ENGINE = MergeTree() ORDER BY id");
            TableEnvironment env = environmentWithCatalog();
            env.useCatalog("ch");

            Assertions.assertTrue(Arrays.asList(env.listDatabases()).contains(database));
            Assertions.assertEquals(List.of("events"), Arrays.asList(env.listTables("ch", database)));
            env.executeSql("INSERT INTO ch.`" + database + "`.events VALUES (1, 'one')").await();

            List<GenericRecord> rows = readBack("id, name", database, "events", 1);
            Assertions.assertEquals(1, rows.size());
            Assertions.assertEquals("one", rows.get(0).getString("name"));
        } finally {
            ClickHouseServerForTests.executeSql("DROP DATABASE IF EXISTS `" + database + "` SYNC");
        }
    }
}

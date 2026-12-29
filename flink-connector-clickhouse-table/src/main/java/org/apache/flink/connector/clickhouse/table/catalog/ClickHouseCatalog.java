package org.apache.flink.connector.clickhouse.table.catalog;

import com.clickhouse.client.api.metadata.TableSchema;

import org.apache.flink.connector.clickhouse.table.schema.CatalogSchemaDeriver;
import org.apache.flink.connector.clickhouse.table.schema.DerivedSchema;
import org.apache.flink.connector.clickhouse.table.schema.SchemaResolverOptions;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogDatabase;
import org.apache.flink.table.catalog.CatalogFunction;
import org.apache.flink.table.catalog.CatalogPartition;
import org.apache.flink.table.catalog.CatalogPartitionSpec;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.DatabaseNotExistException;
import org.apache.flink.table.catalog.exceptions.FunctionNotExistException;
import org.apache.flink.table.catalog.exceptions.PartitionNotExistException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.table.catalog.exceptions.TableNotPartitionedException;
import org.apache.flink.table.catalog.stats.CatalogColumnStatistics;
import org.apache.flink.table.catalog.stats.CatalogTableStatistics;
import org.apache.flink.table.expressions.Expression;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.Factory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.flink.connector.clickhouse.table.ClickHouseConnectorOptions.DATABASE;
import static org.apache.flink.connector.clickhouse.table.ClickHouseConnectorOptions.TABLE;
import static org.apache.flink.connector.clickhouse.table.catalog.ClickHouseCatalogOptions.DEFAULT_DATABASE;

/**
 * Read-only Flink catalog over a ClickHouse server: lists its databases and tables, and returns
 * each table with a derived Flink schema and the {@code 'connector' = 'clickhouse'} options
 * pre-filled, so that {@code INSERT INTO} needs no per-table DDL.
 *
 * <p>Nothing is cached: every call reads ClickHouse, so a change made there shows at once.
 */
public class ClickHouseCatalog extends AbstractCatalog {

    private static final Logger LOG = LoggerFactory.getLogger(ClickHouseCatalog.class);

    /** Every option of a table but its {@code database} and {@code table}. */
    private final Map<String, String> tableOptions;
    private final CatalogMetadataReader metadata;
    private final ClickHouseCatalogSinkFactory sinkFactory;
    private final boolean exactNumbers;

    /** @param exactNumbers derive the columns whose numbers Flink could change as STRING */
    public ClickHouseCatalog(String name, String defaultDatabase, boolean exactNumbers, Map<String, String> tableOptions,
                             CatalogMetadataClient metadata, DynamicTableSinkFactory sinkFactory) {
        super(name, defaultDatabase);
        this.tableOptions = Collections.unmodifiableMap(new HashMap<>(tableOptions));
        this.metadata = new CatalogMetadataReader(metadata);
        this.sinkFactory = new ClickHouseCatalogSinkFactory(sinkFactory);
        this.exactNumbers = exactNumbers;
    }

    /** Runs at CREATE CATALOG, so a wrong endpoint, credential or default database fails there. */
    @Override
    public void open() throws CatalogException {
        if (!databaseExists(getDefaultDatabase())) {
            throw new ValidationException(String.format(
                    "Default database '%s' of ClickHouse catalog '%s' does not exist — set '%s' to "
                    + "an existing database.",
                    getDefaultDatabase(), getName(), DEFAULT_DATABASE.key()));
        }
    }

    @Override
    public void close() throws CatalogException {
        // Nothing is held between calls.
    }

    // ------------------------------------------------------------------------------------
    // Databases
    // ------------------------------------------------------------------------------------

    @Override
    public List<String> listDatabases() throws CatalogException {
        return metadata.listDatabases();
    }

    @Override
    public CatalogDatabase getDatabase(String databaseName) throws DatabaseNotExistException, CatalogException {
        return metadata.databaseComment(databaseName)
                .map(comment -> new Database(Collections.emptyMap(), comment))
                .orElseThrow(() -> new DatabaseNotExistException(getName(), databaseName));
    }

    @Override
    public boolean databaseExists(String databaseName) throws CatalogException {
        return metadata.databaseComment(databaseName).isPresent();
    }

    // ------------------------------------------------------------------------------------
    // Tables
    // ------------------------------------------------------------------------------------

    /** ClickHouse views are listed here too: to Flink they are tables, not expandable queries. */
    @Override
    public List<String> listTables(String databaseName) throws DatabaseNotExistException, CatalogException {
        List<String> tables = metadata.listTables(databaseName);
        // Only an empty answer leaves open whether the database exists.
        if (tables.isEmpty() && !databaseExists(databaseName)) {
            throw new DatabaseNotExistException(getName(), databaseName);
        }
        return tables;
    }

    @Override
    public List<String> listViews(String databaseName) {
        return Collections.emptyList();
    }

    @Override
    public boolean tableExists(ObjectPath tablePath) throws CatalogException {
        return metadata.tableExists(tablePath);
    }

    /**
     * A table the sink cannot write is returned too, and refused by {@link ClickHouseCatalogSinkFactory}: while
     * this catalog is current, the planner looks up the name of any other catalog as a table here first.
     */
    @Override
    public CatalogBaseTable getTable(ObjectPath tablePath) throws TableNotExistException, CatalogException {
        if (!SchemaResolverOptions.isUnquotedName(tablePath.getObjectName())) {
            // Not described: the name would be spliced into the DESCRIBE unquoted and could read another table.
            if (!tableExists(tablePath)) {
                throw new TableNotExistException(getName(), tablePath);
            }
            return undescribedTable(tablePath, String.format(
                    "ClickHouse table %s cannot be used through the connector: its name needs quoting "
                    + "in SQL, and the ClickHouse client concatenates table names unquoted — only "
                    + "names matching [a-zA-Z_][a-zA-Z0-9_]* work.", tablePath.getFullName()), null);
        }
        TableSchema clickHouseSchema;
        try {
            clickHouseSchema = metadata.describe(tablePath);
        } catch (RuntimeException describeFailure) {
            if (!isListed(tablePath, describeFailure)) {
                throw new TableNotExistException(getName(), tablePath, describeFailure);
            }
            LOG.warn("Table {} could not be described, so it is exposed without its column types: {}",
                    tablePath.getFullName(), describeFailure.getMessage());
            return undescribedTable(tablePath, describeFailure.getMessage(), describeFailure);
        }
        DerivedSchema derived = CatalogSchemaDeriver.derive(clickHouseSchema, tablePath.getFullName(), exactNumbers);
        return new ClickHouseCatalogTable(derived.schema, optionsOf(tablePath),
                derived.unwritableReason().orElse(null), null);
    }

    /**
     * The listing decides, not the server's error: a user without a grant is answered "access denied" for a
     * missing table too. A listing that fails as well says nothing of the table, so the first failure stands.
     */
    private boolean isListed(ObjectPath tablePath, RuntimeException describeFailure) {
        try {
            return tableExists(tablePath);
        } catch (RuntimeException listingFailure) {
            describeFailure.addSuppressed(listingFailure);
            throw describeFailure;
        }
    }

    private CatalogBaseTable undescribedTable(ObjectPath tablePath, String reason, Throwable cause) {
        List<Column> columns = metadata.columnNames(tablePath).stream()
                .map(name -> CatalogSchemaDeriver.placeholder(name, reason))
                .collect(Collectors.toList());
        return new ClickHouseCatalogTable(ResolvedSchema.of(columns), optionsOf(tablePath), reason, cause);
    }

    private Map<String, String> optionsOf(ObjectPath tablePath) {
        Map<String, String> options = new HashMap<>(tableOptions);
        options.put(DATABASE.key(), tablePath.getDatabaseName());
        options.put(TABLE.key(), tablePath.getObjectName());
        return options;
    }

    /** The planner builds the sinks of this catalog's tables through it, so their errors can name the catalog. */
    @Override
    public Optional<Factory> getFactory() {
        return Optional.of(sinkFactory);
    }

    // ------------------------------------------------------------------------------------
    // Partitions, functions and statistics — none here
    // ------------------------------------------------------------------------------------

    @Override
    public List<CatalogPartitionSpec> listPartitions(ObjectPath tablePath)
            throws TableNotExistException, TableNotPartitionedException {
        throw notPartitioned(tablePath);
    }

    @Override
    public List<CatalogPartitionSpec> listPartitions(ObjectPath tablePath, CatalogPartitionSpec partitionSpec)
            throws TableNotExistException, TableNotPartitionedException {
        throw notPartitioned(tablePath);
    }

    @Override
    public List<CatalogPartitionSpec> listPartitionsByFilter(ObjectPath tablePath, List<Expression> filters)
            throws TableNotExistException, TableNotPartitionedException {
        throw notPartitioned(tablePath);
    }

    /** An empty list would let SHOW PARTITIONS answer for a mistyped table name. */
    private TableNotPartitionedException notPartitioned(ObjectPath tablePath) throws TableNotExistException {
        if (!tableExists(tablePath)) {
            throw new TableNotExistException(getName(), tablePath);
        }
        return new TableNotPartitionedException(getName(), tablePath);
    }

    @Override
    public CatalogPartition getPartition(ObjectPath tablePath, CatalogPartitionSpec partitionSpec)
            throws PartitionNotExistException {
        throw new PartitionNotExistException(getName(), tablePath, partitionSpec);
    }

    @Override
    public boolean partitionExists(ObjectPath tablePath, CatalogPartitionSpec partitionSpec) {
        return false;
    }

    @Override
    public List<String> listFunctions(String databaseName) {
        return Collections.emptyList();
    }

    @Override
    public CatalogFunction getFunction(ObjectPath functionPath) throws FunctionNotExistException {
        throw new FunctionNotExistException(getName(), functionPath);
    }

    @Override
    public boolean functionExists(ObjectPath functionPath) {
        return false;
    }

    @Override
    public CatalogTableStatistics getTableStatistics(ObjectPath tablePath) {
        return CatalogTableStatistics.UNKNOWN;
    }

    @Override
    public CatalogColumnStatistics getTableColumnStatistics(ObjectPath tablePath) {
        return CatalogColumnStatistics.UNKNOWN;
    }

    @Override
    public CatalogTableStatistics getPartitionStatistics(ObjectPath tablePath, CatalogPartitionSpec partitionSpec) {
        return CatalogTableStatistics.UNKNOWN;
    }

    @Override
    public CatalogColumnStatistics getPartitionColumnStatistics(ObjectPath tablePath,
                                                                CatalogPartitionSpec partitionSpec) {
        return CatalogColumnStatistics.UNKNOWN;
    }

    // ------------------------------------------------------------------------------------
    // Mutations — refused
    // ------------------------------------------------------------------------------------

    private UnsupportedOperationException readOnly(String statement) {
        return new UnsupportedOperationException(String.format(
                "ClickHouse catalog '%s' is read-only and does not support %s. It mirrors the "
                + "databases and tables of ClickHouse: change those in ClickHouse itself, where "
                + "the catalog sees them immediately, and keep Flink-only objects such as views "
                + "and functions TEMPORARY or in another catalog.",
                getName(), statement));
    }

    @Override
    public void createDatabase(String name, CatalogDatabase database, boolean ignoreIfExists) {
        throw readOnly("CREATE DATABASE");
    }

    @Override
    public void dropDatabase(String name, boolean ignoreIfNotExists, boolean cascade) {
        throw readOnly("DROP DATABASE");
    }

    @Override
    public void alterDatabase(String name, CatalogDatabase newDatabase, boolean ignoreIfNotExists) {
        throw readOnly("ALTER DATABASE");
    }

    @Override
    public void createTable(ObjectPath tablePath, CatalogBaseTable table, boolean ignoreIfExists) {
        throw readOnly("CREATE TABLE or CREATE VIEW");
    }

    @Override
    public void dropTable(ObjectPath tablePath, boolean ignoreIfNotExists) {
        throw readOnly("DROP TABLE");
    }

    @Override
    public void renameTable(ObjectPath tablePath, String newTableName, boolean ignoreIfNotExists) {
        throw readOnly("ALTER TABLE ... RENAME");
    }

    @Override
    public void alterTable(ObjectPath tablePath, CatalogBaseTable newTable, boolean ignoreIfNotExists) {
        throw readOnly("ALTER TABLE");
    }

    @Override
    public void createPartition(ObjectPath tablePath, CatalogPartitionSpec partitionSpec,
                                CatalogPartition partition, boolean ignoreIfExists) {
        throw readOnly("ALTER TABLE ... ADD PARTITION");
    }

    @Override
    public void dropPartition(ObjectPath tablePath, CatalogPartitionSpec partitionSpec, boolean ignoreIfNotExists) {
        throw readOnly("ALTER TABLE ... DROP PARTITION");
    }

    @Override
    public void alterPartition(ObjectPath tablePath, CatalogPartitionSpec partitionSpec,
                               CatalogPartition newPartition, boolean ignoreIfNotExists) {
        throw readOnly("ALTER TABLE ... PARTITION");
    }

    @Override
    public void createFunction(ObjectPath functionPath, CatalogFunction function, boolean ignoreIfExists) {
        throw readOnly("CREATE FUNCTION");
    }

    @Override
    public void alterFunction(ObjectPath functionPath, CatalogFunction newFunction, boolean ignoreIfNotExists) {
        throw readOnly("ALTER FUNCTION");
    }

    @Override
    public void dropFunction(ObjectPath functionPath, boolean ignoreIfNotExists) {
        throw readOnly("DROP FUNCTION");
    }

    @Override
    public void alterTableStatistics(ObjectPath tablePath, CatalogTableStatistics tableStatistics,
                                     boolean ignoreIfNotExists) {
        throw readOnly("ANALYZE TABLE");
    }

    @Override
    public void alterTableColumnStatistics(ObjectPath tablePath, CatalogColumnStatistics columnStatistics,
                                           boolean ignoreIfNotExists) {
        throw readOnly("ANALYZE TABLE");
    }

    @Override
    public void alterPartitionStatistics(ObjectPath tablePath, CatalogPartitionSpec partitionSpec,
                                         CatalogTableStatistics partitionStatistics, boolean ignoreIfNotExists) {
        throw readOnly("ANALYZE TABLE");
    }

    @Override
    public void alterPartitionColumnStatistics(ObjectPath tablePath, CatalogPartitionSpec partitionSpec,
                                               CatalogColumnStatistics columnStatistics,
                                               boolean ignoreIfNotExists) {
        throw readOnly("ANALYZE TABLE");
    }

    /** flink-table-common ships only the interface. */
    private static final class Database implements CatalogDatabase {

        private final Map<String, String> properties;
        private final String comment;

        private Database(Map<String, String> properties, String comment) {
            this.properties = Collections.unmodifiableMap(new HashMap<>(properties));
            this.comment = comment;
        }

        @Override
        public Map<String, String> getProperties() {
            return properties;
        }

        @Override
        public String getComment() {
            return comment;
        }

        @Override
        public CatalogDatabase copy() {
            return this;
        }

        @Override
        public CatalogDatabase copy(Map<String, String> newProperties) {
            return new Database(newProperties, comment);
        }

        @Override
        public Optional<String> getDescription() {
            return Optional.of(comment);
        }

        @Override
        public Optional<String> getDetailedDescription() {
            return Optional.empty();
        }
    }
}

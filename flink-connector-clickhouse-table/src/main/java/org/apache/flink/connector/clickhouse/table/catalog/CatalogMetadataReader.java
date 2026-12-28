package org.apache.flink.connector.clickhouse.table.catalog;

import com.clickhouse.client.api.metadata.TableSchema;

import org.apache.flink.table.catalog.ObjectPath;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * What {@link ClickHouseCatalog} asks of ClickHouse, in terms of databases and tables: holds the
 * {@code system} queries, whose listing of a table decides whether it exists.
 */
final class CatalogMetadataReader {

    private static final String LIST_DATABASES = "SELECT name FROM system.databases ORDER BY name";
    private static final String DATABASE_COMMENT =
            "SELECT comment FROM system.databases WHERE name = {database:String}";
    // Temporary tables carry an empty database name, so no listing returns them.
    private static final String LIST_TABLES =
            "SELECT name FROM system.tables WHERE database = {database:String} ORDER BY name";
    private static final String FIND_TABLE =
            "SELECT name FROM system.tables WHERE database = {database:String} AND name = {table:String}";

    private final CatalogMetadataClient client;

    CatalogMetadataReader(CatalogMetadataClient client) {
        this.client = Objects.requireNonNull(client, "client");
    }

    List<String> listDatabases() {
        return client.queryColumn(LIST_DATABASES, Collections.emptyMap());
    }

    /** Empty when the database does not exist. */
    Optional<String> databaseComment(String database) {
        List<String> comments =
                client.queryColumn(DATABASE_COMMENT, Collections.singletonMap("database", database));
        return comments.isEmpty() ? Optional.empty() : Optional.of(Objects.toString(comments.get(0), ""));
    }

    /** Empty for a missing database too. */
    List<String> listTables(String database) {
        return client.queryColumn(LIST_TABLES, Collections.singletonMap("database", database));
    }

    boolean tableExists(ObjectPath table) {
        Map<String, Object> parameters = new HashMap<>();
        parameters.put("database", table.getDatabaseName());
        parameters.put("table", table.getObjectName());
        return !client.queryColumn(FIND_TABLE, parameters).isEmpty();
    }

    /**
     * A failure is passed on as is for a table {@code system.tables} lists. The listing decides, not the
     * server's error: a user without a grant is answered "access denied" for a missing table too.
     */
    TableSchema describe(ObjectPath table) throws TableAbsentException {
        try {
            return client.describe(table.getDatabaseName(), table.getObjectName());
        } catch (RuntimeException describeFailure) {
            if (isListed(table, describeFailure)) {
                throw describeFailure;
            }
            throw new TableAbsentException(describeFailure);
        }
    }

    private boolean isListed(ObjectPath table, RuntimeException describeFailure) {
        try {
            return tableExists(table);
        } catch (RuntimeException listingFailure) {
            // A listing that fails too says nothing of the table, so the first failure stands.
            describeFailure.addSuppressed(listingFailure);
            return true;
        }
    }

    /** {@code system.tables} does not list the table; the cause is the DESCRIBE that failed. */
    static final class TableAbsentException extends Exception {

        private static final long serialVersionUID = 1L;

        private TableAbsentException(RuntimeException describeFailure) {
            super(describeFailure);
        }
    }
}

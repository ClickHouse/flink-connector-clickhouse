package org.apache.flink.connector.clickhouse.table.catalog;

import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.metadata.TableSchema;

import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.util.ExceptionUtils;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * What {@link ClickHouseCatalog} asks of ClickHouse, in terms of databases and tables: holds the
 * {@code system} queries and knows which server errors mean that a table is absent.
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

    /** The server's code for a DESCRIBE whose database is absent; {@link ServerException#TABLE_NOT_FOUND} is the table's. */
    private static final int UNKNOWN_DATABASE = 81;

    /** The server checks grants before existence, so it answers this for a missing table the user has no grant on. */
    private static final int ACCESS_DENIED = 497;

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

    /** {@code tableOptions} address {@code table}; any failure but its absence is passed on as is. */
    TableSchema describe(ObjectPath table, Map<String, String> tableOptions) throws TableAbsentException {
        try {
            return client.describe(tableOptions);
        } catch (RuntimeException e) {
            if (isAbsent(table, e)) {
                throw new TableAbsentException(e);
            }
            throw e;
        }
    }

    private boolean isAbsent(ObjectPath table, Throwable describeFailure) {
        int code = ExceptionUtils.findThrowable(describeFailure, ServerException.class)
                .map(ServerException::getCode)
                .orElse(ServerException.CODE_UNKNOWN);
        if (code == ServerException.TABLE_NOT_FOUND || code == UNKNOWN_DATABASE) {
            return true;
        }
        return code == ACCESS_DENIED && !tableExists(table);
    }

    /** The table or its database does not exist; the cause is the server's answer. */
    static final class TableAbsentException extends Exception {

        private static final long serialVersionUID = 1L;

        private TableAbsentException(RuntimeException describeFailure) {
            super(describeFailure);
        }
    }
}

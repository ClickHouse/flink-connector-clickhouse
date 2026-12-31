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
    private static final String LIST_COLUMNS =
            "SELECT name FROM system.columns WHERE database = {database:String} AND table = {table:String} ORDER BY position";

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
        return !client.queryColumn(FIND_TABLE, tableParameters(table)).isEmpty();
    }

    /** For a table that cannot be described. */
    List<String> columnNames(ObjectPath table) {
        return client.queryColumn(LIST_COLUMNS, tableParameters(table));
    }

    private static Map<String, Object> tableParameters(ObjectPath table) {
        Map<String, Object> parameters = new HashMap<>();
        parameters.put("database", table.getDatabaseName());
        parameters.put("table", table.getObjectName());
        return parameters;
    }

    TableSchema describe(ObjectPath table) {
        return client.describe(table.getDatabaseName(), table.getObjectName());
    }
}

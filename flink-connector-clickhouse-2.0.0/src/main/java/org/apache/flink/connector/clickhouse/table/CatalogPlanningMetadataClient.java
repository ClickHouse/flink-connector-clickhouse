package org.apache.flink.connector.clickhouse.table;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientMisconfigurationException;
import com.clickhouse.client.api.metadata.TableSchema;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.clickhouse.sink.ClickHouseClientConfig;
import org.apache.flink.connector.clickhouse.table.catalog.CatalogMetadataClient;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.exceptions.CatalogException;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.flink.connector.clickhouse.table.ClickHouseConnectorOptions.CLIENT_OPTIONS_PREFIX;
import static org.apache.flink.connector.clickhouse.table.ClickHouseConnectorOptions.URL;

/** The catalog's reads, made through the sink factory's planning client and introspection. */
final class CatalogPlanningMetadataClient implements CatalogMetadataClient {

    private final Map<String, String> metadataOptions;

    CatalogPlanningMetadataClient(Map<String, String> metadataOptions) {
        this.metadataOptions = metadataOptions;
    }

    @Override
    public List<String> queryColumn(String sql, Map<String, Object> parameters) {
        Configuration options = Configuration.fromMap(metadataOptions);
        ClickHouseClientConfig clientConfig =
                ClickHouseDynamicTableSinkFactory.buildClientConfig(metadataOptions, options);
        Client client;
        try {
            client = clientConfig.createPlanningClient(Map.of());
        } catch (IllegalArgumentException | ClientMisconfigurationException e) {
            // build() alone, worded as the sink factory words it: a rejected option is not a failed read.
            throw new ValidationException(String.format(
                    "Invalid '%s*' option or option combination — the ClickHouse client rejected it: %s",
                    CLIENT_OPTIONS_PREFIX, withCause(e)), e);
        }
        try (Client metadataClient = client) {
            return metadataClient.queryAll(sql, parameters).stream()
                    .map(row -> row.getString(1))
                    .collect(Collectors.toList());
        } catch (Exception e) {
            throw new CatalogException(String.format(
                    "Could not read the metadata of ClickHouse at %s — %s",
                    options.get(URL), ClickHouseDynamicTableSinkFactory.rootMessage(e)), e);
        }
    }

    /** build() names an unreadable SSL file or bad password only in a cause. */
    private static String withCause(Throwable e) {
        return e.getCause() == null ? e.getMessage()
                : e.getMessage() + " (" + ClickHouseDynamicTableSinkFactory.rootMessage(e.getCause()) + ")";
    }

    @Override
    public TableSchema describe(Map<String, String> tableOptions) {
        Configuration options = Configuration.fromMap(tableOptions);
        return ClickHouseDynamicTableSinkFactory.introspect(
                options, ClickHouseDynamicTableSinkFactory.buildClientConfig(tableOptions, options));
    }
}

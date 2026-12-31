package org.apache.flink.connector.clickhouse.table;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.clickhouse.table.catalog.ClickHouseCatalog;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.factories.FactoryUtil;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.apache.flink.connector.clickhouse.table.ClickHouseConnectorOptions.CLIENT_OPTIONS_PREFIX;
import static org.apache.flink.connector.clickhouse.table.ClickHouseConnectorOptions.DATABASE;
import static org.apache.flink.connector.clickhouse.table.ClickHouseConnectorOptions.SERVER_SETTINGS_PREFIX;
import static org.apache.flink.connector.clickhouse.table.ClickHouseConnectorOptions.SINK_TIMEZONE;
import static org.apache.flink.connector.clickhouse.table.ClickHouseConnectorOptions.TABLE;
import static org.apache.flink.connector.clickhouse.table.ClickHouseConnectorOptions.URL;
import static org.apache.flink.connector.clickhouse.table.catalog.ClickHouseCatalogOptions.DEFAULT_DATABASE;
import static org.apache.flink.connector.clickhouse.table.catalog.ClickHouseCatalogOptions.EXACT_NUMBERS;

/**
 * Flink SQL factory for {@code CREATE CATALOG ... WITH ('type' = 'clickhouse')}. Besides the
 * connection it takes every option of the SQL sink, checks them as the sink factory would and
 * hands them to each table the catalog returns.
 */
public class ClickHouseCatalogFactory implements CatalogFactory {

    public static final String IDENTIFIER = ClickHouseDynamicTableSinkFactory.IDENTIFIER;

    /** Always there, so the catalog's own queries depend on no user database. */
    private static final String METADATA_DATABASE = "system";

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> options = new ClickHouseDynamicTableSinkFactory().requiredOptions();
        // The catalog fills these two in per table.
        options.remove(DATABASE);
        options.remove(TABLE);
        return options;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> options = new ClickHouseDynamicTableSinkFactory().optionalOptions();
        options.add(DEFAULT_DATABASE);
        options.add(EXACT_NUMBERS);
        return options;
    }

    @Override
    public Catalog createCatalog(Context context) {
        FactoryUtil.CatalogFactoryHelper helper = FactoryUtil.createCatalogFactoryHelper(this, context);
        helper.validateExcept(CLIENT_OPTIONS_PREFIX, SERVER_SETTINGS_PREFIX);

        Map<String, String> tableOptions = tableOptions(context.getOptions());
        Map<String, String> metadataOptions = metadataOptions(tableOptions);
        validateAsTableOptions(metadataOptions);

        return new ClickHouseCatalog(context.getName(), helper.getOptions().get(DEFAULT_DATABASE),
                helper.getOptions().get(EXACT_NUMBERS), tableOptions, new CatalogPlanningMetadataClient(metadataOptions), new ClickHouseDynamicTableSinkFactory());
    }

    /** What every table of the catalog is returned with, short of its own database and table. */
    Map<String, String> tableOptions(Map<String, String> catalogOptions) {
        Map<String, String> tableOptions = new HashMap<>(catalogOptions);
        catalogOnlyOptions().forEach(option -> tableOptions.remove(option.key()));
        tableOptions.put(FactoryUtil.CONNECTOR.key(), ClickHouseDynamicTableSinkFactory.IDENTIFIER);
        return tableOptions;
    }

    /** The sink factory refuses an option it does not declare, so these stay off the tables. */
    private Set<ConfigOption<?>> catalogOnlyOptions() {
        ClickHouseDynamicTableSinkFactory sinkFactory = new ClickHouseDynamicTableSinkFactory();
        Set<ConfigOption<?>> options = new HashSet<>(requiredOptions());
        options.addAll(optionalOptions());
        options.removeAll(sinkFactory.requiredOptions());
        options.removeAll(sinkFactory.optionalOptions());
        return options;
    }

    /** The table options as the catalog's own queries use them. */
    static Map<String, String> metadataOptions(Map<String, String> tableOptions) {
        Map<String, String> metadataOptions = new HashMap<>(tableOptions);
        metadataOptions.put(DATABASE.key(), METADATA_DATABASE);
        return metadataOptions;
    }

    /** The sink factory's own checks, so a bad option fails at CREATE CATALOG, not at the first INSERT. */
    private static void validateAsTableOptions(Map<String, String> tableOptions) {
        Configuration options = Configuration.fromMap(tableOptions);
        ClickHouseDynamicTableSinkFactory.validateBatchingOptions(options);
        ClickHouseDynamicTableSinkFactory.validateUrl(options.get(URL));
        ClickHouseDynamicTableSinkFactory.parseSinkTimezone(options.get(SINK_TIMEZONE));
        ClickHouseDynamicTableSinkFactory.buildClientConfig(tableOptions, options);
    }
}

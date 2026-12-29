package org.apache.flink.connector.clickhouse.table.catalog;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.table.catalog.CommonCatalogOptions;

/**
 * The options {@code CREATE CATALOG ... WITH ('type' = 'clickhouse')} adds to the connection and
 * sink options of {@code ClickHouseConnectorOptions}, which the catalog hands on to its tables.
 */
public final class ClickHouseCatalogOptions {

    private ClickHouseCatalogOptions() {}

    public static final ConfigOption<String> DEFAULT_DATABASE = ConfigOptions
            .key(CommonCatalogOptions.DEFAULT_DATABASE_KEY)
            .stringType()
            .defaultValue("default")
            .withDescription("ClickHouse database that is current after USE CATALOG; it must exist.");

    /** Catalog-only: it shapes the derived types, which an OPTIONS hint comes too late for. */
    public static final ConfigOption<Boolean> EXACT_NUMBERS = ConfigOptions
            .key("exact-numbers")
            .booleanType()
            .defaultValue(false)
            .withDescription("Derive every Decimal and unsigned integer column as STRING, so that a number is stored "
                    + "exactly or fails the job. By default Flink casts a number to the column's type before the sink "
                    + "sees it, which rounds a DECIMAL or turns it into NULL.");
}

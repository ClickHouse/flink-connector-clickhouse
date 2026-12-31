package org.apache.flink.connector.clickhouse.table.catalog;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.factories.DynamicTableSinkFactory;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.apache.flink.connector.clickhouse.table.ClickHouseConnectorOptions.SINK_STRICT_NUMERIC_MAPPING;
import static org.apache.flink.connector.clickhouse.table.catalog.ClickHouseCatalogOptions.EXACT_NUMBERS;

/**
 * The connector's sink factory as {@link ClickHouseCatalog} hands it to the planner: the same sink,
 * refusing a table it cannot write, and with a strict numeric mapping rejection naming what the user of a
 * derived schema can change.
 */
final class ClickHouseCatalogSinkFactory implements DynamicTableSinkFactory {

    private final DynamicTableSinkFactory sinkFactory;

    ClickHouseCatalogSinkFactory(DynamicTableSinkFactory sinkFactory) {
        this.sinkFactory = Objects.requireNonNull(sinkFactory, "sinkFactory");
    }

    @Override
    public String factoryIdentifier() {
        return sinkFactory.factoryIdentifier();
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return sinkFactory.requiredOptions();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return sinkFactory.optionalOptions();
    }

    @Override
    public Set<ConfigOption<?>> forwardOptions() {
        return sinkFactory.forwardOptions();
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        CatalogTable table = context.getCatalogTable().getOrigin();
        if (table instanceof ClickHouseCatalogTable) {
            ((ClickHouseCatalogTable) table).checkWritable();
        }
        try {
            return sinkFactory.createDynamicTableSink(context);
        } catch (ValidationException e) {
            throw isStrictRejection(e, context.getCatalogTable().getOptions()) ? withCatalogRemedy(e) : e;
        }
    }

    /** Told by its wording: Flink's unsupported-option error lists the option's key too. */
    private static boolean isStrictRejection(ValidationException failure, Map<String, String> tableOptions) {
        // The wording first: an unparsable value of the option is itself reported as a ValidationException.
        return failure.getMessage() != null
                && failure.getMessage().contains("which '" + SINK_STRICT_NUMERIC_MAPPING.key() + "' forbids")
                && isStrict(tableOptions);
    }

    private static ValidationException withCatalogRemedy(ValidationException failure) {
        return new ValidationException(String.format(
                "%s A catalog table's Flink types are derived, so this one cannot be redeclared: set '%s' = 'true' "
                + "on the catalog to derive the column as STRING, or turn '%s' off.",
                failure.getMessage(), EXACT_NUMBERS.key(), SINK_STRICT_NUMERIC_MAPPING.key()), failure);
    }

    private static boolean isStrict(Map<String, String> options) {
        return Configuration.fromMap(options).get(SINK_STRICT_NUMERIC_MAPPING);
    }
}

package org.apache.flink.connector.clickhouse.table.catalog;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.factories.DynamicTableSinkFactory;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.apache.flink.connector.clickhouse.table.ClickHouseConnectorOptions.SINK_STRICT_NUMERIC_MAPPING;

/**
 * The connector's sink factory as {@link ClickHouseCatalog} hands it to the planner: the same sink,
 * with strict numeric mapping extended to derived Decimals, and its rejections naming what the user
 * of a derived schema can change.
 */
final class ClickHouseCatalogSinkFactory implements DynamicTableSinkFactory {

    private final DynamicTableSinkFactory sinkFactory;
    /** False when only an OPTIONS hint can have turned strict mapping on. */
    private final boolean strictCatalog;

    ClickHouseCatalogSinkFactory(DynamicTableSinkFactory sinkFactory, Map<String, String> catalogTableOptions) {
        this.sinkFactory = Objects.requireNonNull(sinkFactory, "sinkFactory");
        this.strictCatalog = isStrict(catalogTableOptions);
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
        DynamicTableSink sink;
        try {
            sink = sinkFactory.createDynamicTableSink(context);
        } catch (ValidationException e) {
            throw isStrictRejection(e, context.getCatalogTable().getOptions()) ? withCatalogRemedy(e) : e;
        }
        checkNoDecimalIsRounded(context);
        return sink;
    }

    /** Checked here, as the sink cannot tell a derived scale from one the user chose. */
    private void checkNoDecimalIsRounded(Context context) {
        ResolvedCatalogTable table = context.getCatalogTable();
        if (!isStrict(table.getOptions())) {
            return;
        }
        // Refused rather than skipped: only the catalog's own table knows its rounded Decimals.
        if (!(table.getOrigin() instanceof ClickHouseCatalogTable)) {
            throw new ValidationException(String.format(
                    "ClickHouse catalog table %s did not reach the sink as the catalog returned it (as %s), so "
                    + "whether Flink rounds its DECIMAL columns is unknown and '%s' cannot be honoured. To "
                    + "insert without it, %s.",
                    context.getObjectIdentifier().asSummaryString(), table.getOrigin().getClass().getName(),
                    SINK_STRICT_NUMERIC_MAPPING.key(), turnStrictMappingOff()));
        }
        List<String> rounded = ((ClickHouseCatalogTable) table.getOrigin()).roundedDecimalColumns();
        if (!rounded.isEmpty()) {
            throw new ValidationException(String.format(
                    "ClickHouse column(s) %s have more fractional digits than the DECIMAL derived for them, so "
                    + "Flink rounds inserted values, which '%s' forbids. To accept the rounding, %s. To keep "
                    + "more digits, declare the table with CREATE TEMPORARY TABLE and the scale you need.",
                    String.join(", ", rounded), SINK_STRICT_NUMERIC_MAPPING.key(), turnStrictMappingOff()));
        }
    }

    /** Told by its wording: Flink's unsupported-option error lists the option's key too. */
    private static boolean isStrictRejection(ValidationException failure, Map<String, String> tableOptions) {
        // The wording first: an unparsable value of the option is itself reported as a ValidationException.
        return failure.getMessage() != null
                && failure.getMessage().contains("which '" + SINK_STRICT_NUMERIC_MAPPING.key() + "' forbids")
                && isStrict(tableOptions);
    }

    private ValidationException withCatalogRemedy(ValidationException failure) {
        return new ValidationException(String.format(
                "%s A catalog table's Flink types are derived, so this one cannot be redeclared: %s.",
                failure.getMessage(), turnStrictMappingOff()), failure);
    }

    private String turnStrictMappingOff() {
        String option = SINK_STRICT_NUMERIC_MAPPING.key();
        return strictCatalog
                ? String.format("remove '%s' from the catalog, or override it for a statement with "
                        + "/*+ OPTIONS('%s' = 'false') */", option, option)
                : String.format("remove '%s' from the statement's OPTIONS hint", option);
    }

    private static boolean isStrict(Map<String, String> options) {
        return Configuration.fromMap(options).get(SINK_STRICT_NUMERIC_MAPPING);
    }
}

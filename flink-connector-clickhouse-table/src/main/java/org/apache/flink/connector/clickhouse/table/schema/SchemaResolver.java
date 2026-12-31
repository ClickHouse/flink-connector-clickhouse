package org.apache.flink.connector.clickhouse.table.schema;

import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;

import org.apache.flink.connector.clickhouse.data.ClickHousePayload;
import org.apache.flink.connector.clickhouse.table.data.FieldAccessor;
import org.apache.flink.connector.clickhouse.table.data.ValueConverter;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static com.clickhouse.utils.writer.DataWriter.unwrapSimpleAggregateFunction;

/**
 * Pure function from {@code (ResolvedSchema, ClickHouse TableSchema, options)} to the
 * ordered {@code List<ResolvedColumnMapping>} driving the typed sink. All planning-time
 * schema errors are raised here as {@link ValidationException}s.
 *
 * <p>Columns match by name, case-sensitively; only physical columns participate; column
 * order is the Flink schema's order.
 */
public final class SchemaResolver {

    private static final Logger LOG = LoggerFactory.getLogger(SchemaResolver.class);

    /**
     * Targets whose {@code Nullable} form DataWriter cannot write a null to yet (issue #144);
     * the canary test pins each entry and triggers its removal once the writer is fixed.
     */
    static final Set<ClickHouseDataType> NULL_HANDLING_BROKEN_TARGETS = EnumSet.of(
            ClickHouseDataType.UInt8, ClickHouseDataType.UInt16,
            ClickHouseDataType.UInt32, ClickHouseDataType.UInt64);

    private SchemaResolver() {}

    public static List<ResolvedColumnMapping> resolve(ResolvedSchema flinkSchema,
                                                      TableSchema clickHouseSchema,
                                                      SchemaResolverOptions options) {
        Map<String, ClickHouseColumn> clickHouseColumns = columnsByName(clickHouseSchema);
        ServerComputedColumns serverComputed = ServerComputedColumns.of(flinkSchema, clickHouseSchema);
        String qualifiedTable = options.database + "." + options.table;
        TypeMappingOptions typeMapping = options.typeMapping();

        List<ResolvedColumnMapping> mappings = new ArrayList<>();
        List<String> decimals = new ArrayList<>();
        List<RowType.RowField> fields = physicalRowType(flinkSchema).getFields();
        for (int i = 0; i < fields.size(); i++) {
            RowType.RowField field = fields.get(i);
            ClickHouseColumn column = clickHouseColumns.get(field.getName());
            if (column == null) {
                if (options.ignoreUnknownFlinkColumns) {
                    continue;
                }
                throw unknownFlinkColumn(field.getName(), clickHouseColumns, qualifiedTable);
            }
            // After the unknown-column skip: a dropped column never becomes a payload key.
            checkNotReservedName(field.getName());
            // Skipped, not resolved: an INSERT column list may legally omit a server-computed
            // column, so the sink rejects it once the statement is known.
            if (serverComputed.contains(field.getName())) {
                continue;
            }
            mappings.add(resolveColumn(i, field, column, typeMapping));
            if (carriesDecimal(field.getType())) {
                decimals.add(field.getName());
            }
        }
        if (options.strictNumericMapping) {
            warnOnDecimals(decimals, qualifiedTable);
        }

        warnOnOmittedColumnsWithoutDefaults(clickHouseSchema, mappedNames(mappings), qualifiedTable);
        checkNotEmpty(mappings, serverComputed, qualifiedTable);
        return mappings;
    }

    /** True iff any resolved target contains a JSON column — drives the JSON auto-enable. */
    public static boolean targetsJsonColumn(List<ResolvedColumnMapping> mappings) {
        return mappings.stream().anyMatch(m -> containsJson(m.column));
    }

    // ------------------------------------------------------------------------------------
    // Per-column resolution
    // ------------------------------------------------------------------------------------

    private static ResolvedColumnMapping resolveColumn(int fieldIndex, RowType.RowField field,
                                                       ClickHouseColumn column,
                                                       TypeMappingOptions typeMapping) {
        ClickHouseColumn effective = unwrapSimpleAggregateFunction(column);
        ValueConverter converter = converterFor(field, column, typeMapping);
        checkNullability(field, column, effective);
        FieldAccessor accessor = FieldAccessor.of(
                RowData.createFieldGetter(field.getType(), fieldIndex), converter);
        return new ResolvedColumnMapping(column, accessor);
    }

    private static ValueConverter converterFor(RowType.RowField field, ClickHouseColumn column,
                                               TypeMappingOptions typeMapping) {
        try {
            return ClickHouseTypeMapper.converterFor(field.getType(), column, typeMapping, field.getName());
        } catch (TypeMappingException e) {
            throw asValidationException(e, field, column);
        }
    }

    private static ValidationException asValidationException(TypeMappingException e,
                                                             RowType.RowField field,
                                                             ClickHouseColumn column) {
        if (e.getKind() == TypeMappingException.Kind.TARGET_UNSUPPORTED) {
            return new ValidationException(String.format(
                    "ClickHouse column '%s %s' is not yet supported by the sink (%s). "
                    + "Exclude the column from the Flink schema to let the server default apply.",
                    column.getColumnName(), column.getOriginalTypeName(), e.getMessage()));
        }
        return new ValidationException(String.format(
                "Column '%s': Flink type %s cannot be written to ClickHouse column '%s %s' — %s.",
                field.getName(), field.getType().asSummaryString(),
                column.getColumnName(), column.getOriginalTypeName(), e.getMessage()));
    }

    private static void checkNullability(RowType.RowField field, ClickHouseColumn column,
                                         ClickHouseColumn effective) {
        if (!field.getType().isNullable()) {
            return;
        }
        checkTargetIsNullable(field, column, effective);
        checkTargetNullHandlingWorks(field, column, effective);
    }

    /** A byte-exact header cannot carry a null, so the target column must be Nullable. */
    private static void checkTargetIsNullable(RowType.RowField field, ClickHouseColumn column,
                                              ClickHouseColumn effective) {
        if (!effective.isNullable()) {
            throw new ValidationException(String.format(
                    "Column '%s': Flink type %s is nullable but ClickHouse column '%s %s' is not "
                    + "Nullable — a null cannot be written byte-exactly. Declare the Flink column "
                    + "NOT NULL%s.",
                    field.getName(), field.getType().asSummaryString(),
                    column.getColumnName(), column.getOriginalTypeName(),
                    ClickHouseTypeMapper.nullableWrapperHint(
                            effective, " or make the ClickHouse column Nullable")));
        }
    }

    private static void checkTargetNullHandlingWorks(RowType.RowField field, ClickHouseColumn column,
                                                     ClickHouseColumn effective) {
        if (NULL_HANDLING_BROKEN_TARGETS.contains(effective.getDataType())) {
            throw new ValidationException(String.format(
                    "Column '%s': nullable Flink type %s cannot be written to ClickHouse column "
                    + "'%s %s' — null handling for Nullable(UInt8/16/32/64) is broken in the current "
                    + "DataWriter (see issue #144). Declare the Flink column NOT NULL until the fix lands.",
                    field.getName(), field.getType().asSummaryString(),
                    column.getColumnName(), column.getOriginalTypeName()));
        }
    }

    /** The payload map key {@code __clickhouse_raw__} is reserved for STRING-mode payloads. */
    private static void checkNotReservedName(String name) {
        if (ClickHousePayload.RAW_KEY.equals(name)) {
            throw new ValidationException(String.format(
                    "Column '%s' collides with the connector's reserved payload key and cannot be "
                    + "used as a sink column. Rename the column.", name));
        }
    }

    // ------------------------------------------------------------------------------------
    // Whole-schema checks
    // ------------------------------------------------------------------------------------

    /**
     * An omitted ClickHouse column gets its server-side DEFAULT; without one the server still
     * fills the type default (0/''/empty) because the writer sets
     * {@code input_format_defaults_for_omitted_fields=1}. That may be unintentional, so warn.
     * MATERIALIZED/ALIAS/EPHEMERAL columns are exempt.
     */
    private static void warnOnOmittedColumnsWithoutDefaults(TableSchema clickHouseSchema,
                                                            Set<String> mappedNames,
                                                            String qualifiedTable) {
        for (ClickHouseColumn column : clickHouseSchema.getColumns()) {
            if (mappedNames.contains(column.getColumnName()) || !isRequired(column)) {
                continue;
            }
            LOG.warn("ClickHouse column '{} {}' in {} is neither Nullable nor has a DEFAULT "
                    + "and is missing from the Flink schema — every insert fills it with the "
                    + "type default (0/''/empty).",
                    column.getColumnName(), column.getOriginalTypeName(), qualifiedTable);
        }
    }

    /** Flink casts a query's value to the declared DECIMAL before the sink, so no check here can see what that lost. */
    private static void warnOnDecimals(List<String> decimals, String qualifiedTable) {
        if (!decimals.isEmpty()) {
            LOG.warn("'sink.strict-numeric-mapping' cannot protect the DECIMAL columns {} of {}: Flink rounds a value "
                    + "with more fractional digits and turns one with more integer digits into NULL before the sink "
                    + "sees it. Declare them STRING to fail on such values instead; for a catalog table, set "
                    + "'exact-numbers' on the catalog.", decimals, qualifiedTable);
        }
    }

    /** True iff {@code type} is or contains a DECIMAL. */
    static boolean carriesDecimal(LogicalType type) {
        return type.getTypeRoot() == LogicalTypeRoot.DECIMAL
                || type.getChildren().stream().anyMatch(SchemaResolver::carriesDecimal);
    }

    private static boolean isRequired(ClickHouseColumn column) {
        if (column.hasDefault()) {
            return false;
        }
        return !unwrapSimpleAggregateFunction(column).isNullable();
    }

    private static void checkNotEmpty(List<ResolvedColumnMapping> mappings,
                                      ServerComputedColumns serverComputed, String qualifiedTable) {
        if (!mappings.isEmpty()) {
            return;
        }
        // Nothing is writable, so no INSERT column list can rescue this — name the real reason now.
        serverComputed.checkNotWritten(Optional.empty(), false);
        throw new ValidationException(String.format(
                "None of the Flink schema columns map to ClickHouse table %s — nothing to insert.",
                qualifiedTable));
    }

    private static ValidationException unknownFlinkColumn(String name,
                                                          Map<String, ClickHouseColumn> clickHouseColumns,
                                                          String qualifiedTable) {
        return new ValidationException(String.format(
                "Column '%s' declared in the Flink schema does not exist in %s. "
                + "ClickHouse columns: %s. "
                + "Set 'sink.ignore-unknown-flink-columns' = 'true' to drop it instead.",
                name, qualifiedTable, String.join(", ", clickHouseColumns.keySet())));
    }

    // ------------------------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------------------------

    /** Only physical columns participate; computed/metadata columns never reach the sink. */
    static RowType physicalRowType(ResolvedSchema flinkSchema) {
        return (RowType) flinkSchema.toPhysicalRowDataType().getLogicalType();
    }

    static Map<String, ClickHouseColumn> columnsByName(TableSchema clickHouseSchema) {
        // LinkedHashMap keeps the table's column order for error messages.
        return clickHouseSchema.getColumns().stream().collect(Collectors.toMap(
                ClickHouseColumn::getColumnName, c -> c,
                (a, b) -> a, LinkedHashMap::new));
    }

    private static Set<String> mappedNames(List<ResolvedColumnMapping> mappings) {
        return mappings.stream().map(ResolvedColumnMapping::columnName).collect(Collectors.toSet());
    }

    private static boolean containsJson(ClickHouseColumn column) {
        if (column.getDataType() == ClickHouseDataType.JSON) {
            return true;
        }
        if (column.hasNestedColumn()) {
            for (ClickHouseColumn nested : column.getNestedColumns()) {
                if (containsJson(nested)) {
                    return true;
                }
            }
        }
        return false;
    }
}

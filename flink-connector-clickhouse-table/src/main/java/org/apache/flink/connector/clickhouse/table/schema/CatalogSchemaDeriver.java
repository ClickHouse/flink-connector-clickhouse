package org.apache.flink.connector.clickhouse.table.schema;

import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;

import org.apache.flink.connector.clickhouse.data.ClickHousePayload;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.utils.TypeConversions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

import static com.clickhouse.utils.writer.DataWriter.unwrapSimpleAggregateFunction;

/**
 * The inverse of {@link SchemaResolver}, for the catalog: the Flink schema of a ClickHouse table,
 * which resolves against the columns it was derived from.
 *
 * <p>MATERIALIZED, ALIAS and EPHEMERAL columns are left out, since no insert can carry them; a
 * column the sink cannot write makes the whole table unwritable, naming the column. That is reported, not
 * thrown: the planner also looks up tables a statement never writes to.
 */
public final class CatalogSchemaDeriver {

    private static final Logger LOG = LoggerFactory.getLogger(CatalogSchemaDeriver.class);

    private CatalogSchemaDeriver() {}

    /** @param exactNumbers the catalog's {@code exact-numbers} */
    public static DerivedSchema derive(TableSchema clickHouseSchema, String qualifiedTable, boolean exactNumbers) {
        List<Column> columns = new ArrayList<>();
        String unwritableReason = null;
        List<String> decimals = new ArrayList<>();
        for (ClickHouseColumn column : clickHouseSchema.getColumns()) {
            if (!ServerComputedColumns.isInsertTarget(column)) {
                continue;
            }
            LogicalType type;
            try {
                checkNotReservedName(column);
                type = flinkType(column, exactNumbers);
            } catch (TypeMappingException | ValidationException e) {
                // Flink itself refuses a ROW field with a blank name.
                columns.add(placeholder(column.getColumnName(), String.format(
                        "%s: not writable by the sink (%s)", column.getOriginalTypeName(), e.getMessage())));
                if (unwritableReason == null) {
                    unwritableReason = unwritableReason(column, qualifiedTable, e);
                }
                continue;
            }
            columns.add(Column.physical(column.getColumnName(), TypeConversions.fromLogicalToDataType(type)));
            if (SchemaResolver.carriesDecimal(type)) {
                decimals.add(column.getColumnName());
            }
        }
        if (!decimals.isEmpty() && unwritableReason == null) {
            LOG.warn("Columns {} of {} are derived as DECIMAL: Flink rounds a value with more fractional digits and "
                    + "turns one with more integer digits into NULL before the sink sees it. Set "
                    + "'exact-numbers' = 'true' on the catalog to fail on such values instead.",
                    decimals, qualifiedTable);
        }
        return new DerivedSchema(ResolvedSchema.of(columns), unwritableReason);
    }

    /** Nullable, so that an INSERT leaving the column out reaches the sink's error and not Flink's NOT NULL check. */
    public static Column placeholder(String columnName, String comment) {
        return Column.physical(columnName, DataTypes.STRING()).withComment(comment);
    }

    private static String unwritableReason(ClickHouseColumn column, String qualifiedTable, RuntimeException e) {
        return String.format(
                "The sink cannot write ClickHouse column '%s %s' of %s (%s), so the catalog's table cannot be "
                + "inserted into. Declare the table with CREATE TEMPORARY TABLE and leave the column out to let "
                + "the server default apply.",
                column.getColumnName(), column.getOriginalTypeName(), qualifiedTable, e.getMessage());
    }

    /** {@link SchemaResolver} refuses the name as a sink column. */
    private static void checkNotReservedName(ClickHouseColumn column) {
        if (ClickHousePayload.RAW_KEY.equals(column.getColumnName())) {
            throw TypeMappingException.targetUnsupported("the name collides with the connector's reserved payload key");
        }
    }

    private static LogicalType flinkType(ClickHouseColumn column, boolean exactNumbers) {
        checkNotNullableTuple(column);
        LogicalType type = CatalogTypeDeriver.toFlinkType(column, exactNumbers);
        // The sink cannot write a null to these yet (issue #144), so they are exposed NOT NULL.
        boolean nullUnwritable = SchemaResolver.NULL_HANDLING_BROKEN_TARGETS.contains(
                unwrapSimpleAggregateFunction(column).getDataType());
        return nullUnwritable ? type.copy(false) : type;
    }

    /** DataWriter writes no null marker for a top-level Tuple, which would corrupt the row. */
    private static void checkNotNullableTuple(ClickHouseColumn column) {
        ClickHouseColumn target = unwrapSimpleAggregateFunction(column);
        if (target.getDataType() == ClickHouseDataType.Tuple && target.isNullable()) {
            throw TypeMappingException.targetUnsupported("a top-level Nullable(Tuple(...)) has no write path");
        }
    }
}

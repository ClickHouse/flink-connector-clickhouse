package org.apache.flink.connector.clickhouse.table.schema;

import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;

import org.apache.flink.connector.clickhouse.data.ClickHousePayload;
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
 * which resolves against the columns it was derived from — except under
 * {@code sink.strict-numeric-mapping}, which no Flink type passes for an unsigned column.
 *
 * <p>MATERIALIZED, ALIAS and EPHEMERAL columns are left out, since no insert can carry them; a
 * column the sink cannot write fails the whole table, naming the column.
 */
public final class CatalogSchemaDeriver {

    private static final Logger LOG = LoggerFactory.getLogger(CatalogSchemaDeriver.class);

    private CatalogSchemaDeriver() {}

    public static ResolvedSchema derive(TableSchema clickHouseSchema, String qualifiedTable) {
        List<Column> columns = new ArrayList<>();
        for (ClickHouseColumn column : clickHouseSchema.getColumns()) {
            if (!ServerComputedColumns.isInsertTarget(column)) {
                continue;
            }
            checkNotReservedName(column, qualifiedTable);
            LogicalType type = flinkType(column, qualifiedTable);
            columns.add(Column.physical(column.getColumnName(), TypeConversions.fromLogicalToDataType(type)));
            if (CatalogTypeDeriver.narrowsDecimal(column)) {
                LOG.warn("ClickHouse column '{} {}' of {} is derived as {}, which has fewer digits than the "
                        + "column — Flink rounds inserted values to that scale and turns a value with too many "
                        + "integer digits into NULL. Declare the table with CREATE TEMPORARY TABLE to choose "
                        + "another precision and scale.",
                        column.getColumnName(), column.getOriginalTypeName(), qualifiedTable,
                        type.asSummaryString());
            }
        }
        return ResolvedSchema.of(columns);
    }

    /** {@link SchemaResolver} refuses the name as a sink column, so no derived schema may carry it. */
    private static void checkNotReservedName(ClickHouseColumn column, String qualifiedTable) {
        if (ClickHousePayload.RAW_KEY.equals(column.getColumnName())) {
            throw new ValidationException(String.format(
                    "ClickHouse column '%s' of %s collides with the connector's reserved payload key, so the "
                    + "catalog cannot expose the table. Declare the table with CREATE TEMPORARY TABLE "
                    + "and leave the column out to let the server default apply.",
                    column.getColumnName(), qualifiedTable));
        }
    }

    private static LogicalType flinkType(ClickHouseColumn column, String qualifiedTable) {
        LogicalType type;
        try {
            checkNotNullableTuple(column);
            type = CatalogTypeDeriver.toFlinkType(column);
        } catch (TypeMappingException e) {
            throw new ValidationException(String.format(
                    "ClickHouse column '%s %s' of %s has no Flink type the sink can write (%s), so the "
                    + "catalog cannot expose the table. Declare the table with CREATE TEMPORARY TABLE "
                    + "and leave the column out to let the server default apply.",
                    column.getColumnName(), column.getOriginalTypeName(), qualifiedTable, e.getMessage()), e);
        }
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

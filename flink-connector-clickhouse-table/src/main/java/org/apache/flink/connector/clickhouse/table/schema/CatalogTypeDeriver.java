package org.apache.flink.connector.clickhouse.table.schema;

import com.clickhouse.data.ClickHouseColumn;

import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.DateType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.SmallIntType;
import org.apache.flink.table.types.logical.TinyIntType;
import org.apache.flink.table.types.logical.VarCharType;

import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static com.clickhouse.utils.writer.DataWriter.unwrapSimpleAggregateFunction;

/**
 * The opposite direction of {@link ClickHouseTypeMapper}, for the catalog: the Flink type to
 * declare for a ClickHouse column, checked against that same matrix.
 */
final class CatalogTypeDeriver {

    /** Neither option shapes a derived type. */
    private static final TypeMappingOptions REVERSE_MAPPING_OPTIONS = new TypeMappingOptions(ZoneOffset.UTC, false);

    private CatalogTypeDeriver() {}

    /**
     * The Flink type a hand-written DDL would declare for {@code column}, or a
     * {@link TypeMappingException} when the sink cannot write the column.
     *
     * @param exactNumbers derive STRING for every number Flink's implicit casts could round or null
     */
    static LogicalType toFlinkType(ClickHouseColumn column, boolean exactNumbers) {
        LogicalType flinkType = counterpartOf(column, exactNumbers);
        // The forward matrix stays the one authority on what is writable.
        ClickHouseTypeMapper.converterFor(flinkType, column, REVERSE_MAPPING_OPTIONS, column.getColumnName());
        return flinkType;
    }

    /** Nullable exactly where the column is, at every nesting level. */
    private static LogicalType counterpartOf(ClickHouseColumn column, boolean exactNumbers) {
        ClickHouseColumn target = unwrapSimpleAggregateFunction(column);
        ClickHouseTypeMapper.checkTargetWritable(target);
        return bareCounterpartOf(target, exactNumbers).copy(target.isNullable());
    }

    private static LogicalType bareCounterpartOf(ClickHouseColumn target, boolean exactNumbers) {
        switch (target.getDataType()) {
            case Bool:
                return new BooleanType();
            case Int8:
                return new TinyIntType();
            case Int16:
                return new SmallIntType();
            case Int32:
                return new IntType();
            case Int64:
                return new BigIntType();
            // Unsigned columns take the narrowest signed Flink type holding their whole range.
            case UInt8:
                return exactNumbers ? VarCharType.STRING_TYPE : new SmallIntType();
            case UInt16:
                return exactNumbers ? VarCharType.STRING_TYPE : new IntType();
            case UInt32:
                return exactNumbers ? VarCharType.STRING_TYPE : new BigIntType();
            case UInt64:
                return exactNumbers ? VarCharType.STRING_TYPE : new DecimalType(20, 0);
            // Wider than Flink's 38 digits: only text carries their whole range.
            case Int128:
            case Int256:
            case UInt128:
            case UInt256:
                return VarCharType.STRING_TYPE;
            case Float32:
                return new FloatType();
            case Float64:
                return new DoubleType();
            case Decimal:
            case Decimal32:
            case Decimal64:
            case Decimal128:
            case Decimal256:
                return exactNumbers || target.getPrecision() > DecimalType.MAX_PRECISION
                        ? VarCharType.STRING_TYPE
                        : new DecimalType(target.getPrecision(), target.getScale());
            case String:
            case FixedString:
            case UUID:
            case JSON:
                return VarCharType.STRING_TYPE;
            case Date:
            case Date32:
                return new DateType();
            // An instant with or without a zone on the column; as TIMESTAMP, a TIMESTAMP_LTZ value would be cast to a wall clock.
            case DateTime:
                return new LocalZonedTimestampType(0);
            case DateTime64:
                return new LocalZonedTimestampType(target.getScale());
            case Array:
                return new ArrayType(counterpartOf(target.getNestedColumns().get(0), exactNumbers));
            case Map:
                // Nullable like every MAP key in Flink DDL; the forward matrix exempts it.
                return new MapType(counterpartOf(target.getKeyInfo(), exactNumbers).copy(true),
                        counterpartOf(target.getValueInfo(), exactNumbers));
            case Tuple:
                return rowCounterpart(target.getNestedColumns(), exactNumbers);
            default:
                throw new IllegalStateException("Writable type " + target.getDataType() + " has no Flink counterpart");
        }
    }

    /** An unnamed Tuple gets Flink's own positional field names. */
    private static LogicalType rowCounterpart(List<ClickHouseColumn> elements, boolean exactNumbers) {
        List<RowType.RowField> fields = new ArrayList<>(elements.size());
        for (int i = 0; i < elements.size(); i++) {
            String name = elements.get(i).getColumnName();
            fields.add(new RowType.RowField(
                    name == null || name.isEmpty() ? "f" + i : name, counterpartOf(elements.get(i), exactNumbers)));
        }
        return new RowType(fields);
    }
}

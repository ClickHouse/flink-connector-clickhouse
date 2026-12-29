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
import org.apache.flink.table.types.logical.TimestampType;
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

    /** Neither option shapes a derived type; the check is the lenient one, as no Flink type passes the strict one for an unsigned column. */
    private static final TypeMappingOptions REVERSE_MAPPING_OPTIONS = new TypeMappingOptions(ZoneOffset.UTC, false);

    private static final int MIN_WIDE_DECIMAL_SCALE = 6;

    private CatalogTypeDeriver() {}

    /**
     * The Flink type a hand-written DDL would declare for {@code column}, or a
     * {@link TypeMappingException} when the sink cannot write the column.
     */
    static LogicalType toFlinkType(ClickHouseColumn column) {
        LogicalType flinkType = counterpartOf(column);
        // The forward matrix stays the one authority on what is writable.
        ClickHouseTypeMapper.converterFor(flinkType, column, REVERSE_MAPPING_OPTIONS, column.getColumnName());
        return flinkType;
    }

    /** True iff a Decimal at any nesting level of a writable {@code column} has more digits than its derived type. */
    static boolean narrowsDecimal(ClickHouseColumn column) {
        ClickHouseColumn target = unwrapSimpleAggregateFunction(column);
        switch (target.getDataType()) {
            // Only these derive their nested columns; a JSON column's typed paths are nested columns too.
            case Array:
            case Map:
            case Tuple:
                return target.getNestedColumns().stream().anyMatch(CatalogTypeDeriver::narrowsDecimal);
            case Decimal:
            case Decimal32:
            case Decimal64:
            case Decimal128:
            case Decimal256:
                return target.getPrecision() > DecimalType.MAX_PRECISION;
            default:
                return false;
        }
    }

    /** Nullable exactly where the column is, at every nesting level. */
    private static LogicalType counterpartOf(ClickHouseColumn column) {
        ClickHouseColumn target = unwrapSimpleAggregateFunction(column);
        ClickHouseTypeMapper.checkTargetWritable(target);
        return bareCounterpartOf(target).copy(target.isNullable());
    }

    private static LogicalType bareCounterpartOf(ClickHouseColumn target) {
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
                return new SmallIntType();
            case UInt16:
                return new IntType();
            case UInt32:
                return new BigIntType();
            case UInt64:
                return new DecimalType(20, 0);
            // Wider than Flink's 38 digits, so only that much of their range is reachable.
            case Int128:
            case Int256:
            case UInt128:
            case UInt256:
                return new DecimalType(DecimalType.MAX_PRECISION, 0);
            case Float32:
                return new FloatType();
            case Float64:
                return new DoubleType();
            case Decimal:
            case Decimal32:
            case Decimal64:
            case Decimal128:
            case Decimal256:
                return decimalCounterpart(target.getPrecision(), target.getScale());
            case String:
            case FixedString:
            case UUID:
            case JSON:
                return VarCharType.STRING_TYPE;
            case Date:
            case Date32:
                return new DateType();
            case DateTime:
                return timestampCounterpart(target, 0);
            case DateTime64:
                return timestampCounterpart(target, target.getScale());
            case Array:
                return new ArrayType(counterpartOf(target.getNestedColumns().get(0)));
            case Map:
                // Nullable like every MAP key in Flink DDL; the forward matrix exempts it.
                return new MapType(counterpartOf(target.getKeyInfo()).copy(true), counterpartOf(target.getValueInfo()));
            case Tuple:
                return rowCounterpart(target.getNestedColumns());
            default:
                throw new IllegalStateException("Writable type " + target.getDataType() + " has no Flink counterpart");
        }
    }

    /** Past Flink's 38 digits, Flink's own split: integer digits first, at least min(scale, 6) fractional. */
    private static DecimalType decimalCounterpart(int precision, int scale) {
        if (precision <= DecimalType.MAX_PRECISION) {
            return new DecimalType(precision, scale);
        }
        int integerDigits = precision - scale;
        return new DecimalType(DecimalType.MAX_PRECISION,
                Math.max(DecimalType.MAX_PRECISION - integerDigits, Math.min(scale, MIN_WIDE_DECIMAL_SCALE)));
    }

    /** A column naming its zone holds instants; without one it is a wall clock in {@code sink.timezone}. */
    private static LogicalType timestampCounterpart(ClickHouseColumn target, int precision) {
        return target.hasTimeZone() ? new LocalZonedTimestampType(precision) : new TimestampType(precision);
    }

    /** An unnamed Tuple gets Flink's own positional field names. */
    private static LogicalType rowCounterpart(List<ClickHouseColumn> elements) {
        List<RowType.RowField> fields = new ArrayList<>(elements.size());
        for (int i = 0; i < elements.size(); i++) {
            String name = elements.get(i).getColumnName();
            fields.add(new RowType.RowField(
                    name == null || name.isEmpty() ? "f" + i : name, counterpartOf(elements.get(i))));
        }
        return new RowType(fields);
    }
}

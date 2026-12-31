package org.apache.flink.connector.clickhouse.table.schema;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;

import org.apache.flink.connector.clickhouse.table.data.ValueConverter;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.MultisetType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static com.clickhouse.utils.writer.DataWriter.unwrapSimpleAggregateFunction;

/**
 * The (Flink {@code LogicalType}, {@code ClickHouseColumn}) compatibility matrix of the
 * Table API sink: returns the {@link ValueConverter} that turns a Flink-internal value into
 * the plain Java value {@code DataWriter} expects, or throws a {@link TypeMappingException}
 * saying why the pair is rejected.
 *
 * <p>Lossless widening is implicit; a pair that would round a value ({@code DOUBLE} into
 * {@code Float32}, a narrower Decimal scale or timestamp precision) is rejected at planning. A pair
 * whose values may not all fit the column — a narrower or unsigned integer, {@code DECIMAL(p,0)} at an
 * integer's digit boundary, the {@code Date}/{@code DateTime} ranges, {@code FixedString} lengths, UUID
 * text — is checked per record naming the column (the client's writer would fail without it or, for
 * UInt64 inside composites, wrap the value silently). Under {@code sink.strict-numeric-mapping} the
 * numeric pairs, which have a wider column to switch to, are rejected at planning instead. A number
 * carried as text is parsed exactly: Flink never casts to STRING implicitly, so nothing was lost before. Only
 * {@code STRING} carries one, as Flink cuts or pads text to the length of a {@code CHAR(n)}/{@code VARCHAR(n)}.
 *
 * <p>{@code build*Converter} methods run once per column at planning time; {@code toPayload*}
 * methods run per record on the TaskManager. Wrapper shedding is shared with the write path
 * (DataWriter#unwrapSimpleAggregateFunction).
 */
public final class ClickHouseTypeMapper {

    /** One matrix row: maps a pair to a converter or throws {@link TypeMappingException}. */
    @FunctionalInterface
    private interface TypeMappingRule {
        ValueConverter apply(LogicalType flinkType, ClickHouseColumn target, TypeMappingOptions options, String columnPathText);
    }

    /** ClickHouse types the sink can write, after unwrapping transparent wrappers. */
    // Package-private so the DataWriter cross-check test can pin it against the real dispatch.
    static final Set<ClickHouseDataType> WRITABLE_TARGETS = EnumSet.of(
            ClickHouseDataType.Bool,
            ClickHouseDataType.Int8, ClickHouseDataType.Int16, ClickHouseDataType.Int32,
            ClickHouseDataType.Int64, ClickHouseDataType.Int128, ClickHouseDataType.Int256,
            ClickHouseDataType.UInt8, ClickHouseDataType.UInt16, ClickHouseDataType.UInt32,
            ClickHouseDataType.UInt64, ClickHouseDataType.UInt128, ClickHouseDataType.UInt256,
            ClickHouseDataType.Float32, ClickHouseDataType.Float64,
            ClickHouseDataType.Decimal, ClickHouseDataType.Decimal32, ClickHouseDataType.Decimal64,
            ClickHouseDataType.Decimal128, ClickHouseDataType.Decimal256,
            ClickHouseDataType.String, ClickHouseDataType.FixedString,
            ClickHouseDataType.UUID, ClickHouseDataType.JSON,
            ClickHouseDataType.Date, ClickHouseDataType.Date32,
            ClickHouseDataType.DateTime, ClickHouseDataType.DateTime64,
            ClickHouseDataType.Array, ClickHouseDataType.Map, ClickHouseDataType.Tuple);

    /**
     * Map key types the sink supports: keys are checkpointed as strings (the state format
     * requires string map keys) and only these types parse back from a string in the
     * client's serializer (integers via parse*, Decimals via new BigDecimal(String)). UInt64
     * is absent because client-v2's SerializerUtils hardcodes Long.parseLong for it, so keys
     * above 2^63-1 fail.
     */
    private static final Set<ClickHouseDataType> STRING_RESTORABLE_MAP_KEY_TARGETS = EnumSet.of(
            ClickHouseDataType.String, ClickHouseDataType.FixedString,
            ClickHouseDataType.Int8, ClickHouseDataType.Int16, ClickHouseDataType.Int32,
            ClickHouseDataType.Int64, ClickHouseDataType.Int128, ClickHouseDataType.Int256,
            ClickHouseDataType.UInt8, ClickHouseDataType.UInt16, ClickHouseDataType.UInt32,
            ClickHouseDataType.UInt128, ClickHouseDataType.UInt256,
            ClickHouseDataType.Decimal, ClickHouseDataType.Decimal32, ClickHouseDataType.Decimal64,
            ClickHouseDataType.Decimal128, ClickHouseDataType.Decimal256);

    // Literal because the client's copies live in deprecated BinaryStreamUtils; DataWriterContractTest pins them.

    static final int UINT8_MAX = 0xFF;
    static final int UINT16_MAX = 0xFFFF;
    static final long UINT32_MAX = 0xFFFFFFFFL;

    /** The largest UInt64 itself — 20 digits admit values above it, so writes re-check. */
    static final BigInteger UINT64_MAX = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);

    /** ClickHouse {@code Date} is UInt16 epoch days, so 2149-06-06 is its last day. */
    static final int DATE_MAX_EPOCH_DAY = UINT16_MAX;

    /** ClickHouse {@code Date32} covers 1900-01-01..2299-12-31, as signed epoch days. */
    static final int DATE32_MIN_EPOCH_DAY = (int) LocalDate.of(1900, 1, 1).toEpochDay();
    static final int DATE32_MAX_EPOCH_DAY = (int) LocalDate.of(2299, 12, 31).toEpochDay();

    /** ClickHouse {@code DateTime} is UInt32 epoch seconds, ending 2106-02-07T06:28:15Z. */
    static final long DATETIME_MAX_EPOCH_SECOND = UINT32_MAX;

    /** ClickHouse {@code DateTime64} covers 1900-01-01T00:00:00Z..2299-12-31T23:59:59Z. */
    static final long DATETIME64_MIN_EPOCH_SECOND =
            LocalDate.of(1900, 1, 1).atStartOfDay().toEpochSecond(ZoneOffset.UTC);
    static final long DATETIME64_MAX_EPOCH_SECOND =
            LocalDate.of(2299, 12, 31).atTime(23, 59, 59).toEpochSecond(ZoneOffset.UTC);

    /** Parsing is quadratic in the digit count, so a longer text is refused unparsed; every value that fits is far shorter. */
    static final int MAX_NUMBER_TEXT_LENGTH = 1000;

    private static final Map<LogicalTypeRoot, TypeMappingRule> RULES = buildRules();

    private ClickHouseTypeMapper() {}

    // ------------------------------------------------------------------------------------
    // Entry points
    // ------------------------------------------------------------------------------------

    /**
     * Returns the converter for one column pair, or throws {@link TypeMappingException}.
     *
     * @param flinkType    the Flink column/field type
     * @param column       the introspected ClickHouse column (wrappers still attached)
     * @param options      sink time zone for {@code TIMESTAMP} wall clocks, and the strictness
     * @param columnPathText column path for runtime error messages (e.g. {@code "props value"})
     */
    public static ValueConverter converterFor(LogicalType flinkType, ClickHouseColumn column,
                                              TypeMappingOptions options, String columnPathText) {
        ClickHouseColumn target = unwrapSimpleAggregateFunction(column);
        checkTargetWritable(target);
        TypeMappingRule rule = RULES.get(flinkType.getTypeRoot());
        if (rule == null) {
            // Only reachable on a Flink generation newer than this build's type-root set.
            throw TypeMappingException.mismatch(
                    "Flink type root " + flinkType.getTypeRoot() + " is unknown to this connector build");
        }
        return rule.apply(flinkType, target, options, columnPathText);
    }

    /** Roots the matrix covers — the guard test asserts this equals all of {@link LogicalTypeRoot}. */
    public static Set<LogicalTypeRoot> registeredRoots() {
        return Collections.unmodifiableSet(RULES.keySet());
    }

    // ------------------------------------------------------------------------------------
    // ClickHouse-side whitelist
    // ------------------------------------------------------------------------------------

    static void checkTargetWritable(ClickHouseColumn target) {
        ClickHouseDataType type = target.getDataType();
        if (WRITABLE_TARGETS.contains(type)) {
            return;
        }
        throw TypeMappingException.targetUnsupported(unsupportedTargetReason(type));
    }

    private static String unsupportedTargetReason(ClickHouseDataType type) {
        switch (type) {
            case Enum8:
            case Enum16:
                return "see issue #43";
            case Variant:
                return "see issue #60";
            case Time:
            case Time64:
                return "see issue #91";
            case Nested:
                // Only reachable with flatten_nested = 0 (the default expands it into Array columns); client-v2
                // 0.11.0 can write it (clickhouse-java#2936) but the sink has no ARRAY<ROW> pairing for it yet.
                return "an un-flattened Nested column is not supported by the sink — declare the "
                        + "column as Array(Tuple(...)), which is what it stores";
            default:
                return "no write path and no unambiguous Flink counterpart";
        }
    }

    /** AggregatingMergeTree aggregates only top-level SimpleAggregateFunction columns; nested, merges keep one row's value. */
    private static ClickHouseColumn rejectNestedSimpleAggregateFunction(ClickHouseColumn column, String position) {
        if (column.getDataType() == ClickHouseDataType.SimpleAggregateFunction) {
            throw TypeMappingException.targetUnsupported(String.format(
                    "SimpleAggregateFunction is only supported as a top-level column; found as %s, where "
                    + "ClickHouse does not aggregate it on merge — declare %s instead",
                    position, unwrapSimpleAggregateFunction(column).getOriginalTypeName()));
        }
        return column;
    }

    // ------------------------------------------------------------------------------------
    // Matrix registration — one entry per LogicalTypeRoot
    // ------------------------------------------------------------------------------------

    private static Map<LogicalTypeRoot, TypeMappingRule> buildRules() {
        Map<LogicalTypeRoot, TypeMappingRule> rules = new EnumMap<>(LogicalTypeRoot.class);

        rules.put(LogicalTypeRoot.BOOLEAN, ClickHouseTypeMapper::buildBooleanConverter);
        rules.put(LogicalTypeRoot.TINYINT, ClickHouseTypeMapper::buildIntegerConverter);
        rules.put(LogicalTypeRoot.SMALLINT, ClickHouseTypeMapper::buildIntegerConverter);
        rules.put(LogicalTypeRoot.INTEGER, ClickHouseTypeMapper::buildIntegerConverter);
        rules.put(LogicalTypeRoot.BIGINT, ClickHouseTypeMapper::buildIntegerConverter);
        rules.put(LogicalTypeRoot.DECIMAL, ClickHouseTypeMapper::buildDecimalConverter);
        rules.put(LogicalTypeRoot.FLOAT, ClickHouseTypeMapper::buildFloatingPointConverter);
        rules.put(LogicalTypeRoot.DOUBLE, ClickHouseTypeMapper::buildFloatingPointConverter);
        rules.put(LogicalTypeRoot.CHAR, ClickHouseTypeMapper::buildStringConverter);
        rules.put(LogicalTypeRoot.VARCHAR, ClickHouseTypeMapper::buildStringConverter);
        rules.put(LogicalTypeRoot.DATE, ClickHouseTypeMapper::buildDateConverter);
        rules.put(LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE, ClickHouseTypeMapper::buildTimestampConverter);
        rules.put(LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE, ClickHouseTypeMapper::buildTimestampLtzConverter);
        rules.put(LogicalTypeRoot.ARRAY, ClickHouseTypeMapper::buildArrayConverter);
        rules.put(LogicalTypeRoot.MAP, ClickHouseTypeMapper::buildMapConverter);
        rules.put(LogicalTypeRoot.MULTISET, ClickHouseTypeMapper::buildMultisetConverter);
        rules.put(LogicalTypeRoot.ROW, ClickHouseTypeMapper::buildRowConverter);

        rules.put(LogicalTypeRoot.BINARY, rejected(
                "the sink does not yet support binary types (DataWriter lacks a byte[] write path)"));
        rules.put(LogicalTypeRoot.VARBINARY, rejected(
                "the sink does not yet support binary types (DataWriter lacks a byte[] write path)"));
        rules.put(LogicalTypeRoot.TIME_WITHOUT_TIME_ZONE, rejected(
                "ClickHouse Time/Time64 are still experimental and the sink has no write path yet (see issue #91)"));
        rules.put(LogicalTypeRoot.TIMESTAMP_WITH_TIME_ZONE, rejected(
                "TIMESTAMP WITH TIME ZONE is not supported — use TIMESTAMP or TIMESTAMP_LTZ"));
        rules.put(LogicalTypeRoot.INTERVAL_YEAR_MONTH, rejected(
                "INTERVAL cannot be a ClickHouse table column"));
        rules.put(LogicalTypeRoot.INTERVAL_DAY_TIME, rejected(
                "INTERVAL cannot be a ClickHouse table column"));
        rules.put(LogicalTypeRoot.NULL, rejected(
                "the NULL type is a planner artifact — CAST the value to a real type"));
        rules.put(LogicalTypeRoot.SYMBOL, rejected(
                "the SYMBOL type is a planner artifact — CAST the value to a real type"));
        rules.put(LogicalTypeRoot.RAW, rejected(
                "RAW is opaque Java bytes — CAST the value to a concrete SQL type"));
        rules.put(LogicalTypeRoot.DISTINCT_TYPE, rejected(
                "DISTINCT types are not supported — CAST the value to its source type"));
        rules.put(LogicalTypeRoot.STRUCTURED_TYPE, rejected(
                "structured types are not supported — use ROW instead"));
        rules.put(LogicalTypeRoot.UNRESOLVED, rejected(
                "the type is unresolved — this is a planner inconsistency"));

        // Roots newer than the flink-table-common floor this module compiles against (2.1 adds
        // both): registered by name so the exhaustiveness guard holds on every Flink generation.
        registerIfPresent(rules, "VARIANT", rejected(
                "VARIANT is not supported — ClickHouse Variant has no write path yet (see issue #60)"));
        registerIfPresent(rules, "DESCRIPTOR", rejected(
                "DESCRIPTOR is a planner artifact of process table functions and cannot be a column"));

        return rules;
    }

    private static void registerIfPresent(Map<LogicalTypeRoot, TypeMappingRule> rules, String root, TypeMappingRule rule) {
        try {
            rules.put(LogicalTypeRoot.valueOf(root), rule);
        } catch (IllegalArgumentException e) {
            // This Flink generation predates the root, so nothing can reach it.
        }
    }

    private static TypeMappingRule rejected(String reason) {
        return (flinkType, target, options, columnPathText) -> {
            throw TypeMappingException.mismatch(reason);
        };
    }

    // ------------------------------------------------------------------------------------
    // Scalar rows
    // ------------------------------------------------------------------------------------

    private static ValueConverter buildBooleanConverter(LogicalType flinkType, ClickHouseColumn target,
                                                       TypeMappingOptions options, String columnPathText) {
        if (target.getDataType() == ClickHouseDataType.Bool) {
            return value -> value;
        }
        throw noConversion(flinkType, "Bool");
    }

    /**
     * TINYINT..BIGINT into any integer column. A column holding the whole source range takes the
     * value as is; a narrower or unsigned one checks every value, since the wire format would store
     * an out-of-range value wrapped.
     */
    private static ValueConverter buildIntegerConverter(LogicalType flinkType, ClickHouseColumn target,
                                                        TypeMappingOptions options, String columnPathText) {
        ClickHouseDataType targetType = target.getDataType();
        if (!INTEGER_TARGETS.contains(targetType)) {
            throw noConversion(flinkType, "Int8..Int256, UInt8..UInt256");
        }
        int sourceBits = integerBits(flinkType.getTypeRoot());
        int targetBits = targetType.getByteLength() * 8;
        if (targetType.isSigned() && targetBits == sourceBits) {
            return value -> value;
        }
        if (targetType.isSigned() && targetBits > sourceBits) {
            return toDataWriterType(targetType);
        }
        return rangeCheckedInteger(targetType, toDataWriterType(targetType), options, columnPathText);
    }

    private static final Set<ClickHouseDataType> INTEGER_TARGETS = EnumSet.of(
            ClickHouseDataType.Int8, ClickHouseDataType.Int16, ClickHouseDataType.Int32,
            ClickHouseDataType.Int64, ClickHouseDataType.Int128, ClickHouseDataType.Int256,
            ClickHouseDataType.UInt8, ClickHouseDataType.UInt16, ClickHouseDataType.UInt32,
            ClickHouseDataType.UInt64, ClickHouseDataType.UInt128, ClickHouseDataType.UInt256);

    /** The Java type DataWriter's dispatch takes for each integer column, from any Flink integer. */
    private static ValueConverter toDataWriterType(ClickHouseDataType target) {
        switch (target) {
            case Int8:                            return value -> (byte) ((Number) value).longValue();
            case Int16:                           return value -> (short) ((Number) value).longValue();
            case Int32: case UInt8: case UInt16:  return value -> (int) ((Number) value).longValue();
            case Int64: case UInt32: case UInt64: return value -> ((Number) value).longValue();
            default:                              return value -> BigInteger.valueOf(((Number) value).longValue());
        }
    }

    private static int integerBits(LogicalTypeRoot root) {
        switch (root) {
            case TINYINT:  return 8;
            case SMALLINT: return 16;
            case INTEGER:  return 32;
            default:       return 64;
        }
    }

    /** The column's bounds clamped to long — only UInt64 and wider exceed it, where only a negative can fail. */
    private static ValueConverter rangeCheckedInteger(ClickHouseDataType targetType, ValueConverter toTarget,
                                                      TypeMappingOptions options, String columnPathText) {
        BigInteger min = integerMin(targetType);
        BigInteger max = integerMax(targetType);
        long lowest = min.max(BigInteger.valueOf(Long.MIN_VALUE)).longValue();
        long highest = max.min(BigInteger.valueOf(Long.MAX_VALUE)).longValue();
        String range = targetType + " range " + min + ".." + max;
        if (options.strictNumeric) {
            throw strictNumericRejects("values outside the " + range);
        }
        return value -> {
            long v = ((Number) value).longValue();
            if (v < lowest || v > highest) {
                throw new IllegalArgumentException(
                        "Column '" + columnPathText + "': value " + v + " is outside the " + range);
            }
            return toTarget.convert(value);
        };
    }

    private static ValueConverter buildDecimalConverter(LogicalType flinkType, ClickHouseColumn target,
                                                        TypeMappingOptions options, String columnPathText) {
        DecimalType decimalType = (DecimalType) flinkType;
        int precision = decimalType.getPrecision();
        int scale = decimalType.getScale();
        switch (target.getDataType()) {
            case Decimal:
            case Decimal32:
            case Decimal64:
            case Decimal128:
            case Decimal256:
                checkDecimalFits(precision, scale, target);
                return value -> ((DecimalData) value).toBigDecimal();
            case Int8:
            case Int16:
            case Int32:
            case Int64:
            case Int128:
            case Int256:
            case UInt8:
            case UInt16:
            case UInt32:
            case UInt64:
            case UInt128:
            case UInt256:
                checkDecimalFitsInteger(precision, scale, target);
                return buildIntegerDecimalConverter(target.getDataType(), precision, options, columnPathText);
            default:
                throw noConversion(flinkType,
                        "Decimal(p,s); with s = 0 also any Int8..Int256 or UInt8..UInt256 whose digits cover p");
        }
    }

    private static void checkDecimalFits(int precision, int scale, ClickHouseColumn target) {
        int targetPrecision = target.getPrecision();
        int targetScale = target.getScale();
        if (targetScale < scale) {
            throw TypeMappingException.mismatch(String.format(
                    "scale %d exceeds the column's scale %d", scale, targetScale));
        }
        if (targetPrecision - targetScale < precision - scale) {
            throw TypeMappingException.mismatch(String.format(
                    "%d integer digits exceed the column's %d integer digits",
                    precision - scale, targetPrecision - targetScale));
        }
    }

    private static void checkDecimalFitsInteger(int precision, int scale, ClickHouseColumn target) {
        if (scale != 0) {
            throw TypeMappingException.mismatch(String.format(
                    "scale %d has a fractional part; only DECIMAL(p, 0) can be written to an integer column",
                    scale));
        }
        int maxDigits = target.getDataType().getMaxPrecision();
        if (precision > maxDigits) {
            throw TypeMappingException.mismatch(String.format(
                    "precision %d exceeds %s's %d digits", precision, target.getDataType(), maxDigits));
        }
    }

    /**
     * DECIMAL(p, 0) → integer. The planning gate admits up to the target's digit count, which at
     * that boundary still lets values overflow (UInt64 ends at 18446744073709551615 within 20
     * digits), and a sign never fits an unsigned column — so boundary precisions and unsigned
     * targets are range-checked per record; a narrower signed DECIMAL always fits and is not.
     */
    private static ValueConverter buildIntegerDecimalConverter(ClickHouseDataType targetType, int precision,
                                                               TypeMappingOptions options, String columnPathText) {
        ValueConverter narrow = integerNarrowing(targetType);
        if (targetType.isSigned() && precision < targetType.getMaxPrecision()) {
            return value -> narrow.convert(((DecimalData) value).toBigDecimal().toBigIntegerExact());
        }
        BigInteger min = integerMin(targetType);
        BigInteger max = integerMax(targetType);
        if (options.strictNumeric) {
            throw strictNumericRejects("values outside the " + targetType + " range " + min + ".." + max);
        }
        return value -> {
            BigInteger integer = ((DecimalData) value).toBigDecimal().toBigIntegerExact();
            checkIntegerRange(integer, targetType, min, max, columnPathText);
            return narrow.convert(integer);
        };
    }

    private static void checkIntegerRange(BigInteger integer, ClickHouseDataType targetType,
                                          BigInteger min, BigInteger max, String columnPathText) {
        if (integer.signum() < 0 && !targetType.isSigned()) {
            throw new IllegalArgumentException(
                    "Column '" + columnPathText + "': value " + integer
                    + " is negative and cannot be written to the unsigned type " + targetType);
        }
        if (integer.compareTo(min) < 0 || integer.compareTo(max) > 0) {
            throw new IllegalArgumentException(
                    "Column '" + columnPathText + "': value " + integer
                    + " is outside the " + targetType + " range " + min + ".." + max);
        }
    }

    private static BigInteger integerMin(ClickHouseDataType type) {
        return type.isSigned()
                ? BigInteger.ONE.shiftLeft(type.getByteLength() * 8 - 1).negate()
                : BigInteger.ZERO;
    }

    private static BigInteger integerMax(ClickHouseDataType type) {
        return BigInteger.ONE.shiftLeft(type.getByteLength() * 8 - (type.isSigned() ? 1 : 0))
                .subtract(BigInteger.ONE);
    }

    /** Narrows a BigInteger to the Java type DataWriter's dispatch takes for the target. */
    private static ValueConverter integerNarrowing(ClickHouseDataType type) {
        switch (type) {
            case Int8:   return value -> ((BigInteger) value).byteValueExact();
            case Int16:  return value -> ((BigInteger) value).shortValueExact();
            case Int32:
            case UInt8:
            case UInt16: return value -> ((BigInteger) value).intValueExact();
            case Int64:
            case UInt32: return value -> ((BigInteger) value).longValueExact();
            default:     return value -> value;
        }
    }

    /** FLOAT into Float32/Float64, DOUBLE into Float64 only: Float32 would round almost every double. */
    private static ValueConverter buildFloatingPointConverter(LogicalType flinkType, ClickHouseColumn target,
                                                              TypeMappingOptions options, String columnPathText) {
        boolean fromDouble = flinkType.getTypeRoot() == LogicalTypeRoot.DOUBLE;
        switch (target.getDataType()) {
            case Float64:
                return fromDouble ? value -> value : value -> ((Float) value).doubleValue();
            case Float32:
                if (fromDouble) {
                    throw TypeMappingException.mismatch("Float32 would round DOUBLE values to single precision — "
                            + "CAST the value to FLOAT to round it explicitly, or use a Float64 column");
                }
                return value -> value;
            default:
                throw noConversion(flinkType, fromDouble ? "Float64" : "Float32, Float64");
        }
    }

    /** {@code CHAR}/{@code VARCHAR} arrive as {@link StringData}; every target starts from its text. */
    private static ValueConverter buildStringConverter(LogicalType flinkType, ClickHouseColumn target,
                                                       TypeMappingOptions options, String columnPathText) {
        switch (target.getDataType()) {
            case String:
            case JSON:
                return Object::toString;
            case FixedString:
                return buildFixedStringConverter(target.getPrecision(), columnPathText);
            case UUID:
                return buildUuidConverter(columnPathText);
            case Decimal:
            case Decimal32:
            case Decimal64:
            case Decimal128:
            case Decimal256:
                checkUnboundedText(flinkType);
                return buildTextDecimalConverter(target.getPrecision(), target.getScale(), columnPathText);
            // Not Int8..Int64: Flink has their exact types and casts nothing wider to them implicitly.
            case Int128:
            case Int256:
            case UInt8:
            case UInt16:
            case UInt32:
            case UInt64:
            case UInt128:
            case UInt256:
                checkUnboundedText(flinkType);
                return buildTextIntegerConverter(target.getDataType(), columnPathText);
            default:
                throw noConversion(flinkType, "String, FixedString(n), UUID, JSON"
                        + (isUnboundedText(flinkType) ? ", Decimal(p,s), Int128, Int256, UInt8..UInt256" : ""));
        }
    }

    /** Cut to its declared length, '123456.78' would arrive here as another valid number. */
    private static void checkUnboundedText(LogicalType flinkType) {
        if (!isUnboundedText(flinkType)) {
            throw TypeMappingException.mismatch("Flink cuts or pads text to the declared length before the sink "
                    + "sees it, which can change a number; declare it STRING");
        }
    }

    private static boolean isUnboundedText(LogicalType flinkType) {
        return flinkType instanceof VarCharType && ((VarCharType) flinkType).getLength() == VarCharType.MAX_LENGTH;
    }

    /** Text into Decimal(p, s): the value must fit as it is; only trailing zeros may exceed the scale. */
    private static ValueConverter buildTextDecimalConverter(int precision, int scale, String columnPathText) {
        int maxIntegerDigits = precision - scale;
        return value -> {
            String text = value.toString();
            BigDecimal number = parseNumber(text, columnPathText);
            if (number.scale() > scale || integerDigits(number) > maxIntegerDigits) {
                throw new IllegalArgumentException(String.format(
                        "Column '%s': value %s does not fit Decimal(%d, %d) exactly",
                        columnPathText, text, precision, scale));
            }
            return number.setScale(scale);
        };
    }

    private static ValueConverter buildTextIntegerConverter(ClickHouseDataType targetType, String columnPathText) {
        ValueConverter narrow = integerNarrowing(targetType);
        BigInteger min = integerMin(targetType);
        BigInteger max = integerMax(targetType);
        int maxDigits = targetType.getMaxPrecision();
        return value -> {
            String text = value.toString();
            BigDecimal number = parseNumber(text, columnPathText);
            if (number.scale() > 0) {
                throw new IllegalArgumentException(
                        "Column '" + columnPathText + "': value " + text + " is not an integer, as " + targetType + " needs");
            }
            if (integerDigits(number) > maxDigits) {
                throw new IllegalArgumentException(
                        "Column '" + columnPathText + "': value " + text
                        + " is outside the " + targetType + " range " + min + ".." + max);
            }
            BigInteger integer = number.toBigIntegerExact();
            checkIntegerRange(integer, targetType, min, max, columnPathText);
            return narrow.convert(integer);
        };
    }

    /** Without trailing zeros, so that scale and digits are those the value needs. */
    private static BigDecimal parseNumber(String text, String columnPathText) {
        if (text.length() > MAX_NUMBER_TEXT_LENGTH) {
            throw new IllegalArgumentException(String.format(
                    "Column '%s': value of %d characters is too long to be a number (limit %d)",
                    columnPathText, text.length(), MAX_NUMBER_TEXT_LENGTH));
        }
        try {
            return new BigDecimal(text).stripTrailingZeros();
        } catch (ArithmeticException | NumberFormatException e) {
            throw new IllegalArgumentException("Column '" + columnPathText + "': value is not a number: " + text, e);
        }
    }

    /** Checked before a value is expanded: '1E999999999' would otherwise fill the heap. */
    private static long integerDigits(BigDecimal number) {
        return number.signum() == 0 ? 0 : (long) number.precision() - number.scale();
    }

    /** Checked whatever the CHAR/VARCHAR length: a value that needed no cast may exceed its declared length, and the client's own check throws without the column name. */
    private static ValueConverter buildFixedStringConverter(int maxBytes, String columnPathText) {
        return value -> {
            String text = value.toString();
            int byteLength = utf8ByteLength(text);
            if (byteLength > maxBytes) {
                throw new IllegalArgumentException(String.format(
                        "Column '%s': value of %d bytes does not fit FixedString(%d): %s",
                        columnPathText, byteLength, maxBytes, text));
            }
            return text;
        };
    }

    /** Allocation-free for ASCII (the per-record hot path); the writer re-encodes anyway. */
    private static int utf8ByteLength(String text) {
        for (int i = 0; i < text.length(); i++) {
            if (text.charAt(i) >= 0x80) {
                return text.getBytes(StandardCharsets.UTF_8).length;
            }
        }
        return text.length();
    }

    private static ValueConverter buildUuidConverter(String columnPathText) {
        return value -> {
            String text = value.toString();
            // fromString also zero-expands forms like '1-1-1-1-1'; accept only the canonical form.
            if (!isCanonicalUuid(text)) {
                throw new IllegalArgumentException(
                        "Column '" + columnPathText + "': value is not a valid UUID: " + text);
            }
            return UUID.fromString(text);
        };
    }

    private static boolean isCanonicalUuid(String text) {
        if (text.length() != 36) {
            return false;
        }
        for (int i = 0; i < 36; i++) {
            char c = text.charAt(i);
            if (i == 8 || i == 13 || i == 18 || i == 23) {
                if (c != '-') {
                    return false;
                }
            } else if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'))) {
                return false;
            }
        }
        return true;
    }

    private static ValueConverter buildDateConverter(LogicalType flinkType, ClickHouseColumn target,
                                                     TypeMappingOptions options, String columnPathText) {
        switch (target.getDataType()) {
            case Date32:
                return rangeCheckedEpochDayConverter(columnPathText, DATE32_MIN_EPOCH_DAY, DATE32_MAX_EPOCH_DAY,
                        "Date32 range 1900-01-01..2299-12-31");
            case Date:
                return rangeCheckedEpochDayConverter(columnPathText, 0, DATE_MAX_EPOCH_DAY,
                        "Date range 1970-01-01..2149-06-06 — use Date32 for a wider range");
            default:
                throw noConversion(flinkType, "Date, Date32");
        }
    }

    /** The client writes days as raw UInt16/Int32, so an out-of-range day would be stored wrapped. */
    private static ValueConverter rangeCheckedEpochDayConverter(String columnPathText, int minEpochDay, int maxEpochDay,
                                                                String rangeText) {
        return value -> {
            int epochDay = (Integer) value;
            if (epochDay < minEpochDay || epochDay > maxEpochDay) {
                throw new IllegalArgumentException(
                        "Column '" + columnPathText + "': DATE value " + LocalDate.ofEpochDay(epochDay)
                        + " is outside the ClickHouse " + rangeText);
            }
            return LocalDate.ofEpochDay(epochDay);
        };
    }

    /** A wall-clock value: interpreted in sink.timezone, written instant-exactly. */
    private static ValueConverter buildTimestampConverter(LogicalType flinkType, ClickHouseColumn target,
                                                          TypeMappingOptions options, String columnPathText) {
        checkDateTimeTargetFits(flinkType, target, ((TimestampType) flinkType).getPrecision());
        ZoneId zone = options.sinkTimezone;   // the converter captures the zone only
        return rangeCheckedDateTimeConverter(target, columnPathText,
                value -> ZonedDateTime.of(((TimestampData) value).toLocalDateTime(), zone));
    }

    /** An instant: the zone cannot change the wire bytes, and UTC keeps the state small. */
    private static ValueConverter buildTimestampLtzConverter(LogicalType flinkType, ClickHouseColumn target,
                                                             TypeMappingOptions options, String columnPathText) {
        checkDateTimeTargetFits(flinkType, target, ((LocalZonedTimestampType) flinkType).getPrecision());
        return rangeCheckedDateTimeConverter(target, columnPathText,
                value -> ZonedDateTime.ofInstant(((TimestampData) value).toInstant(), ZoneOffset.UTC));
    }

    /**
     * Wraps a timestamp converter with the target's instant range: DateTime is UInt32 epoch
     * seconds (the client's writer rejects the rest without naming the column) and DateTime64
     * spans 1900..2299 — less at scale 9, where the client's Int64 tick math wraps silently.
     */
    private static ValueConverter rangeCheckedDateTimeConverter(ClickHouseColumn target, String columnPathText,
                                                                ValueConverter toZonedDateTime) {
        boolean isDateTime64 = target.getDataType() == ClickHouseDataType.DateTime64;
        long minEpochSecond = isDateTime64 ? DATETIME64_MIN_EPOCH_SECOND : 0L;
        long maxEpochSecond = isDateTime64
                ? Math.min(DATETIME64_MAX_EPOCH_SECOND, maxTickSafeEpochSecond(target.getScale()))
                : DATETIME_MAX_EPOCH_SECOND;
        String targetName = isDateTime64 ? "DateTime64" : "DateTime";
        String range = Instant.ofEpochSecond(minEpochSecond) + ".." + Instant.ofEpochSecond(maxEpochSecond);
        return value -> {
            ZonedDateTime converted = (ZonedDateTime) toZonedDateTime.convert(value);
            long epochSecond = converted.toEpochSecond();
            if (epochSecond < minEpochSecond || epochSecond > maxEpochSecond) {
                throw new IllegalArgumentException(
                        "Column '" + columnPathText + "': TIMESTAMP value " + converted
                        + " is outside the ClickHouse " + targetName + " range " + range);
            }
            return converted;
        };
    }

    /** The largest epoch second whose DateTime64 ticks (second × 10^scale + fraction) fit an Int64. */
    private static long maxTickSafeEpochSecond(int scale) {
        long pow = 1L;
        for (int i = 0; i < scale; i++) {
            pow *= 10L;
        }
        return (Long.MAX_VALUE - (pow - 1)) / pow;
    }

    /** The target must be DateTime (scale 0) or DateTime64(s) with s >= the Flink precision. */
    private static void checkDateTimeTargetFits(LogicalType flinkType, ClickHouseColumn target,
                                                int precision) {
        switch (target.getDataType()) {
            case DateTime:
            case DateTime64:
                int columnScale = target.getDataType() == ClickHouseDataType.DateTime
                        ? 0 : target.getScale();
                if (precision > columnScale) {
                    throw TypeMappingException.mismatch(String.format(
                            "precision %d exceeds the column's scale %d", precision, columnScale));
                }
                return;
            default:
                throw noConversion(flinkType, "DateTime, DateTime64(s) with s >= the Flink precision");
        }
    }

    // ------------------------------------------------------------------------------------
    // Composite rows — recursive; nullability is validated structurally
    // ------------------------------------------------------------------------------------

    private static ValueConverter buildArrayConverter(LogicalType flinkType, ClickHouseColumn target,
                                                      TypeMappingOptions options, String columnPathText) {
        requireTargetType(target, ClickHouseDataType.Array, flinkType, "Array(T)");
        LogicalType elementType = ((ArrayType) flinkType).getElementType();
        ClickHouseColumn elementColumn =
                rejectNestedSimpleAggregateFunction(target.getNestedColumns().get(0), "an Array element");
        checkArrayElementNullability(elementType, elementColumn);

        ArrayData.ElementGetter elementGetter = nullCheckingElementGetter(elementType);
        ValueConverter elementConverter = buildNestedConverter(
                elementType, elementColumn, options, columnPathText + " element", "array element");
        boolean nullableElements = elementColumn.isNullable();
        return value -> toPayloadList((ArrayData) value, elementGetter, elementConverter,
                nullableElements, columnPathText);
    }

    /** A nullable Flink element needs {@code Array(Nullable(T))}. */
    private static void checkArrayElementNullability(LogicalType elementType,
                                                     ClickHouseColumn elementColumn) {
        if (elementType.isNullable() && !elementColumn.isNullable()) {
            throw TypeMappingException.mismatch(String.format(
                    "the Flink array element type %s is nullable but the ClickHouse element type %s "
                    + "is not Nullable — declare the element NOT NULL%s",
                    elementType.asSummaryString(), elementColumn.getOriginalTypeName(),
                    nullableWrapperHint(elementColumn, " or make the element Nullable")));
        }
    }

    private static ValueConverter buildMapConverter(LogicalType flinkType, ClickHouseColumn target,
                                                    TypeMappingOptions options, String columnPathText) {
        requireTargetType(target, ClickHouseDataType.Map, flinkType, "Map(K, V)");
        MapType mapType = (MapType) flinkType;
        LogicalType keyType = mapType.getKeyType();
        LogicalType valueType = mapType.getValueType();
        ClickHouseColumn valueColumn = rejectNestedSimpleAggregateFunction(target.getValueInfo(), "a Map value");
        ValueConverter keyConverter = buildMapKeyConverter(keyType, target.getKeyInfo(), options, columnPathText);
        ValueConverter valueConverter = buildMapValueConverter(valueType, valueColumn, options, columnPathText);
        return buildPayloadMapConverter(keyType, keyConverter, valueType, valueConverter,
                valueColumn.isNullable(), isTextNumber(keyType, target.getKeyInfo()), columnPathText);
    }

    /**
     * MULTISET&lt;T&gt; is a map from T to a non-null int count, matched against {@code Map(T', I)} for
     * any integer I. A count is a non-negative Flink {@code int}, so every target from
     * {@code Int32}/{@code UInt32} up holds the whole range; narrower ones are checked per record.
     */
    private static ValueConverter buildMultisetConverter(LogicalType flinkType, ClickHouseColumn target,
                                                         TypeMappingOptions options, String columnPathText) {
        requireTargetType(target, ClickHouseDataType.Map, flinkType, "Map(T, Int8..Int256/UInt8..UInt256)");
        ClickHouseDataType countTarget = checkMultisetCountTarget(target);
        LogicalType elementType = ((MultisetType) flinkType).getElementType();
        LogicalType countType = new IntType(false);
        ValueConverter keyConverter = buildMapKeyConverter(elementType, target.getKeyInfo(), options, columnPathText);
        ValueConverter countConverter =
                buildMultisetCountConverter(columnPathText, countTarget, options);
        return buildPayloadMapConverter(elementType, keyConverter, countType, countConverter, false,
                isTextNumber(elementType, target.getKeyInfo()), columnPathText);
    }

    /** Distinct texts can be one number ('1.0' and '1.00'), so such keys may collide once parsed. */
    private static boolean isTextNumber(LogicalType flinkType, ClickHouseColumn column) {
        boolean text = flinkType.getTypeRoot() == LogicalTypeRoot.CHAR || flinkType.getTypeRoot() == LogicalTypeRoot.VARCHAR;
        return text && column.getDataType() != ClickHouseDataType.String
                && column.getDataType() != ClickHouseDataType.FixedString;
    }

    /**
     * Counts are non-negative by definition, so unlike a signed INT they lose nothing to an unsigned
     * target and only a target below {@code Integer.MAX_VALUE} needs the strict-mode rejection.
     */
    private static ValueConverter buildMultisetCountConverter(String columnPathText,
                                                              ClickHouseDataType countTarget,
                                                              TypeMappingOptions options) {
        BigInteger targetMax = integerMax(countTarget);
        boolean narrowerThanInt = targetMax.compareTo(BigInteger.valueOf(Integer.MAX_VALUE)) < 0;
        long highest = narrowerThanInt ? targetMax.longValue() : Integer.MAX_VALUE;
        String range = countTarget + " count range 0.." + highest;
        if (narrowerThanInt && options.strictNumeric) {
            throw strictNumericRejects("MULTISET counts outside the " + range);
        }
        ValueConverter toTarget = toDataWriterType(countTarget);
        return count -> {
            int value = (Integer) count;
            if (value < 0 || value > highest) {
                throw new IllegalArgumentException(
                        "Column '" + columnPathText + "': MULTISET count " + value
                        + " is outside the " + range);
            }
            return toTarget.convert(value);
        };
    }

    private static ClickHouseDataType checkMultisetCountTarget(ClickHouseColumn target) {
        ClickHouseColumn valueColumn =
                rejectNestedSimpleAggregateFunction(target.getValueInfo(), "the MULTISET count value");
        if (!INTEGER_TARGETS.contains(valueColumn.getDataType())) {
            throw TypeMappingException.mismatch(String.format(
                    "MULTISET counts require an integer Map value type "
                    + "(Int8..Int256, UInt8..UInt256), found %s",
                    target.getValueInfo().getOriginalTypeName()));
        }
        return valueColumn.getDataType();
    }

    /** Shared by MAP and MULTISET: both arrive as {@code MapData} and target a ClickHouse {@code Map}. */
    private static ValueConverter buildPayloadMapConverter(LogicalType keyType, ValueConverter keyConverter,
                                                      LogicalType valueType, ValueConverter valueConverter,
                                                      boolean nullableValues, boolean rejectEqualKeys,
                                                      String columnPathText) {
        ArrayData.ElementGetter keyGetter = nullCheckingElementGetter(keyType);
        ArrayData.ElementGetter valueGetter = nullCheckingElementGetter(valueType);
        return value -> toPayloadMap((MapData) value, keyGetter, valueGetter,
                keyConverter, valueConverter, nullableValues, rejectEqualKeys, columnPathText);
    }

    /**
     * Keys become the payload map's string keys, so the converter stringifies them and the
     * client's serializer parses them back.
     */
    private static ValueConverter buildMapKeyConverter(LogicalType keyType, ClickHouseColumn keyColumn,
                                                       TypeMappingOptions options, String columnPathText) {
        rejectNestedSimpleAggregateFunction(keyColumn, "a Map key");
        checkMapKeyNullability(keyColumn);
        checkMapKeyIsRestorableFromString(keyColumn);
        ValueConverter keyConverter = buildNestedConverter(
                keyType, keyColumn, options, columnPathText + " key", "map key");
        return value -> String.valueOf(keyConverter.convert(value));
    }

    /**
     * ClickHouse Map keys can never be Nullable. Flink SQL marks every MAP key type nullable, so
     * the Flink side is exempt and a null key value fails in {@link #toPayloadMap} instead.
     */
    private static void checkMapKeyNullability(ClickHouseColumn keyColumn) {
        if (keyColumn.isNullable()) {
            throw TypeMappingException.mismatch("ClickHouse Map keys cannot be Nullable");
        }
    }

    private static void checkMapKeyIsRestorableFromString(ClickHouseColumn keyColumn) {
        if (STRING_RESTORABLE_MAP_KEY_TARGETS.contains(keyColumn.getDataType())) {
            return;
        }
        if (keyColumn.getDataType() == ClickHouseDataType.UInt64) {
            throw TypeMappingException.mismatch(
                    "ClickHouse Map keys of type UInt64 are not supported by the sink — map keys "
                    + "are checkpointed as strings and the client serializer restores them with a "
                    + "signed-long parse, which fails for the upper half of the UInt64 range; "
                    + "use an Int64 or UInt128 key column instead");
        }
        throw TypeMappingException.mismatch(String.format(
                "ClickHouse Map key type %s is not supported by the sink — map keys are "
                + "checkpointed as strings and %s cannot be restored from a string",
                keyColumn.getOriginalTypeName(), keyColumn.getDataType()));
    }

    private static ValueConverter buildMapValueConverter(LogicalType valueType, ClickHouseColumn valueColumn,
                                                         TypeMappingOptions options, String columnPathText) {
        checkNestedNullability(valueType, valueColumn, "the Flink map value type " + valueType.asSummaryString());
        return buildNestedConverter(valueType, valueColumn, options, columnPathText + " value", "map value");
    }

    /** A nullable Flink map value or ROW field needs a Nullable element; a NOT NULL one may target either. */
    private static void checkNestedNullability(LogicalType flinkType, ClickHouseColumn target, String flinkElement) {
        if (flinkType.isNullable() && !target.isNullable()) {
            throw TypeMappingException.mismatch(String.format(
                    "%s is nullable but the ClickHouse type %s is not Nullable — declare it NOT NULL%s",
                    flinkElement, target.getOriginalTypeName(),
                    nullableWrapperHint(target, " or make the ClickHouse type Nullable")));
        }
    }

    /**
     * Converts every entry of a {@code MAP}/{@code MULTISET} into the string-keyed {@code Map} the
     * payload carries. A null key, or a null value without a Nullable value type, fails naming the column.
     */
    private static Map<String, Object> toPayloadMap(MapData map,
                                                        ArrayData.ElementGetter keyGetter,
                                                        ArrayData.ElementGetter valueGetter,
                                                        ValueConverter keyConverter,
                                                        ValueConverter valueConverter,
                                                        boolean nullableValues,
                                                        boolean rejectEqualKeys,
                                                        String columnPathText) {
        ArrayData keys = map.keyArray();
        ArrayData values = map.valueArray();
        int size = map.size();
        // initialCapacity is a bucket count, not an entry count — undershoot forces a rehash.
        Map<String, Object> result = new LinkedHashMap<>((int) (size / 0.75f) + 1);
        for (int i = 0; i < size; i++) {
            Object key = keyGetter.getElementOrNull(keys, i);
            if (key == null) {
                throw new IllegalArgumentException(
                        "Column '" + columnPathText + "': null map key cannot be written to ClickHouse");
            }
            Object value = valueGetter.getElementOrNull(values, i);
            if (value == null && !nullableValues) {
                throw new IllegalArgumentException(
                        "Column '" + columnPathText + "': null map value cannot be written to a non-Nullable "
                        + "ClickHouse Map value type");
            }
            String payloadKey = (String) keyConverter.convert(key);
            if (rejectEqualKeys && result.containsKey(payloadKey)) {
                throw new IllegalArgumentException(
                        "Column '" + columnPathText + "': two map keys are the same number " + payloadKey);
            }
            result.put(payloadKey, value == null ? null : valueConverter.convert(value));
        }
        return result;
    }

    /**
     * Converts every element of an {@code ARRAY} into the plain {@code List} the payload carries.
     * Only {@code Array(Nullable(T))} can take a null element; elsewhere it fails naming the column.
     */
    private static List<Object> toPayloadList(ArrayData array, ArrayData.ElementGetter getter,
                                                    ValueConverter elementConverter,
                                                    boolean nullableElements, String columnPathText) {
        int size = array.size();
        List<Object> result = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            Object element = getter.getElementOrNull(array, i);
            if (element == null) {
                if (!nullableElements) {
                    throw new IllegalArgumentException(
                            "Column '" + columnPathText + "': null array element " + (i + 1)
                            + " cannot be written to a non-Nullable ClickHouse Array element type");
                }
                result.add(null);
            } else {
                result.add(elementConverter.convert(element));
            }
        }
        return result;
    }

    /** ROW fields match Tuple elements positionally. */
    private static ValueConverter buildRowConverter(LogicalType flinkType, ClickHouseColumn target,
                                                    TypeMappingOptions options, String columnPathText) {
        requireTargetType(target, ClickHouseDataType.Tuple, flinkType, "Tuple(...)");
        RowType rowType = (RowType) flinkType;
        List<ClickHouseColumn> elements = target.getNestedColumns();
        checkRowFieldCountMatchesTuple(rowType, elements);
        checkNamedTupleOrder(rowType, elements);

        RowData.FieldGetter[] fieldGetters = new RowData.FieldGetter[rowType.getFieldCount()];
        ValueConverter[] fieldConverters = new ValueConverter[rowType.getFieldCount()];
        boolean[] nullableElements = new boolean[rowType.getFieldCount()];
        for (int i = 0; i < rowType.getFieldCount(); i++) {
            RowType.RowField field = rowType.getFields().get(i);
            ClickHouseColumn element =
                    rejectNestedSimpleAggregateFunction(elements.get(i), "the Tuple element at position " + (i + 1));
            fieldGetters[i] = nullCheckingFieldGetter(field.getType(), i);
            fieldConverters[i] = buildRowFieldConverter(field, element, options, columnPathText);
            nullableElements[i] = element.isNullable();
        }
        return value -> toPayloadTuple((RowData) value, fieldGetters, fieldConverters, nullableElements, columnPathText);
    }

    private static void checkRowFieldCountMatchesTuple(RowType rowType, List<ClickHouseColumn> elements) {
        if (rowType.getFieldCount() != elements.size()) {
            throw TypeMappingException.mismatch(String.format(
                    "ROW has %d fields but the Tuple has %d elements",
                    rowType.getFieldCount(), elements.size()));
        }
    }

    /** Binding is positional; the same names as a named Tuple in another order is almost certainly a mistake. */
    private static void checkNamedTupleOrder(RowType rowType, List<ClickHouseColumn> elements) {
        List<String> elementNames = new ArrayList<>(elements.size());
        for (ClickHouseColumn element : elements) {
            if (element.getColumnName() == null || element.getColumnName().isEmpty()) {
                return;
            }
            elementNames.add(element.getColumnName());
        }
        List<String> fieldNames = rowType.getFieldNames();
        if (!fieldNames.equals(elementNames) && new HashSet<>(fieldNames).equals(new HashSet<>(elementNames))) {
            throw TypeMappingException.mismatch(String.format(
                    "ROW fields %s bind to Tuple elements by position, but the Tuple names them %s — "
                    + "reorder the ROW fields to match",
                    fieldNames, elementNames));
        }
    }

    private static ValueConverter buildRowFieldConverter(RowType.RowField field, ClickHouseColumn element,
                                                         TypeMappingOptions options, String columnPathText) {
        checkNestedNullability(field.getType(), element, "the Flink ROW field '" + field.getName() + "'");
        return buildNestedConverter(field.getType(), element, options,
                columnPathText + "." + field.getName(), "ROW field '" + field.getName() + "'");
    }

    /** Converts every field of a {@code ROW} into the {@code Object[]} tuple the payload carries; a null field needs a Nullable element. */
    private static Object[] toPayloadTuple(RowData row, RowData.FieldGetter[] getters,
                                            ValueConverter[] converters, boolean[] nullableElements,
                                            String columnPathText) {
        Object[] result = new Object[getters.length];
        for (int i = 0; i < getters.length; i++) {
            Object field = getters[i].getFieldOrNull(row);
            if (field == null) {
                if (!nullableElements[i]) {
                    throw new IllegalArgumentException(
                            "Column '" + columnPathText + "': null ROW field " + (i + 1)
                            + " cannot be written to a non-Nullable Tuple element");
                }
            } else {
                result[i] = converters[i].convert(field);
            }
        }
        return result;
    }

    // ------------------------------------------------------------------------------------
    // Shared helpers
    // ------------------------------------------------------------------------------------

    /** Flink's getters for NOT NULL types skip {@code isNullAt}; only a nullable copy lets the payload null checks fire. */
    private static ArrayData.ElementGetter nullCheckingElementGetter(LogicalType type) {
        return ArrayData.createElementGetter(type.copy(true));
    }

    private static RowData.FieldGetter nullCheckingFieldGetter(LogicalType type, int position) {
        return RowData.createFieldGetter(type.copy(true), position);
    }

    /** ClickHouse cannot wrap Array, Map, Tuple or its other nested types in Nullable, so the hint is dropped for them. */
    static String nullableWrapperHint(ClickHouseColumn column, String hint) {
        return column.getDataType().isNested() ? "" : hint;
    }

    private static void requireTargetType(ClickHouseColumn target, ClickHouseDataType expected,
                                          LogicalType flinkType, String supportedTargetsText) {
        if (target.getDataType() != expected) {
            throw noConversion(flinkType, supportedTargetsText);
        }
    }

    /** Recurses into a nested pair, prefixing mismatch reasons with the structural context; nested Nullable elements rely on client-v2 0.10.0+ (clickhouse-java#2886). */
    private static ValueConverter buildNestedConverter(LogicalType flinkType, ClickHouseColumn column,
                                                       TypeMappingOptions options, String columnPathText, String context) {
        try {
            return converterFor(flinkType, column, options, columnPathText);
        } catch (TypeMappingException e) {
            if (e.getKind() == TypeMappingException.Kind.TARGET_UNSUPPORTED) {
                throw e;
            }
            throw TypeMappingException.mismatch(context + ": " + e.getMessage());
        }
    }

    /** Under {@code sink.strict-numeric-mapping}, a numeric pair whose values may not all fit is rejected at planning, so no record can fail at write time. */
    private static TypeMappingException strictNumericRejects(String whatCannotFit) {
        return TypeMappingException.mismatch(whatCannotFit
                + " can only be caught per record, which 'sink.strict-numeric-mapping' forbids");
    }

    private static TypeMappingException noConversion(LogicalType flinkType, String supportedTargetsText) {
        return TypeMappingException.mismatch(String.format(
                "no supported conversion; supported ClickHouse types for %s: %s",
                flinkType.asSummaryString(), supportedTargetsText));
    }
}

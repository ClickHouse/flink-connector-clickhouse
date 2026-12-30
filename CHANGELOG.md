## Unreleased
* DataStream API: writes `Time` and `Time64` columns from `Duration` or `LocalTime` (ClickHouse 25.6+)
* Checkpoints that hold buffered `Time` or `Time64` rows can't be restored by 0.3.0 or 0.4.0

## 0.4.0
* Add Flink delegation token support for ClickHouse Cloud JWT auth (DataStream API only) via the new `flink-connector-clickhouse-token` module https://github.com/ClickHouse/flink-connector-clickhouse/pull/172

## 0.3.0
* Add Table API / Flink SQL sink support https://github.com/ClickHouse/flink-connector-clickhouse/pull/165
* Upgrade the ClickHouse Java client (client-v2) to 0.11.1 — restores schema introspection on ClickHouse 26.8+ and compressed reads on 26.9+
* The User-Agent follows the ClickHouse client format, `Flink-ClickHouse-Sink/<version> clickhouse-java-v2/<version> (fv:flink/<version>; api:datastream|table; lv:java/<jvm>; os:<os>; hc:<http client>)`; the Scala version tag is dropped
* Server error 159 (`TIMEOUT_EXCEEDED`) is no longer classified as retryable (client-v2 0.11.1), so such a batch follows the batch failure strategy instead of being retried
* Table API: supports Nullable Map values and Tuple elements
* Checkpoint format V3: checkpoints taken by this version can't be restored by 0.2.0

## 0.2.0 — Map-based payload, RowBinaryWithNamesAndTypes

### Breaking changes

- `POJOConvertor<T>` is replaced by `DataMapper<T>`. The new class has two abstract
  methods: `toMap(input, map)` and `bindings()`. See migration steps below.
- `ClickHousePayload<T>` is no longer generic. The class is now `ClickHousePayload`,
  with a `Map<String, Object> data` field carrying the canonical state.
- Per-row defaults via `RowBinaryWithDefaults` are no longer supported. Use
  `Nullable(...)` columns + `null` in the Map (the explicit null is stored as NULL),
  or omit columns entirely from `bindings()` for whole-batch DEFAULT substitution
  (server-side `input_format_defaults_for_omitted_fields = 1` is set automatically).
- Typed (POJO) sinks now insert as `RowBinaryWithNamesAndTypes`; the
  `setClickHouseFormat(...)` config is ignored in typed mode (warns at open()).
- Builder method `setPOJOConvertor(...)` is removed; the convertor still hangs off
  `setElementConverter(new ClickHouseConvertor<>(MyClass.class, new MyDataMapper()))`.

### Checkpoint migration

- **STRING-mode sinks** restoring v0.1.x checkpoints: works transparently. Legacy
  bytes are wrapped under a reserved Map key and flushed verbatim using the
  sink's currently configured format.
- **Typed (POJO) sinks** restoring v0.1.x checkpoints: NOT supported. The wire format
  has changed. Drain the previous sink before upgrading: stop the source, wait
  for the buffer to flush, take a fresh checkpoint with zero in-flight entries,
  then upgrade.

### Migrating a POJOConvertor to a DataMapper

Before:

    public class MyConvertor extends POJOConvertor<MyPOJO> {
        public MyConvertor(boolean schemaHasDefaults) { super(schemaHasDefaults); }
        @Override public void instrument(DataWriter dw, MyPOJO input) throws IOException {
            dw.writeInt8(input.getByteVal(),  false, ClickHouseDataType.Int8,   false, "byte_col");
            dw.writeString(input.getName(),   false, ClickHouseDataType.String, false, "name");
            dw.writeDecimal(input.getMoney(), false, ClickHouseDataType.Decimal, false, "money", 10, 5);
        }
    }

After:

    public class MyConvertor extends DataMapper<MyPOJO> {
        @Override public void toMap(MyPOJO input, Map<String, Object> map) {
            map.put("byte_val", input.getByteVal());
            map.put("name",     input.getName());
            map.put("money",    input.getMoney());
        }
        @Override public List<ColumnBinding> bindings() {
            return List.of(
                ColumnBinding.scalar ("byte_val", "byte_col", ClickHouseDataType.Int8),
                ColumnBinding.scalar ("name",     "name",     ClickHouseDataType.String),
                ColumnBinding.decimal("money",    "money",    10, 5)
            );
        }
    }

## 0.1.4
* Add JSON type support https://github.com/ClickHouse/flink-connector-clickhouse/pull/106
* Enhance instrument api https://github.com/ClickHouse/flink-connector-clickhouse/pull/99
## 0.1.3
* Added an option to configure the client with server-side parameters. https://github.com/ClickHouse/flink-connector-clickhouse/pull/85 
* Added check if ClickHouse is alive before start. https://github.com/ClickHouse/flink-connector-clickhouse/issues/76 
## 0.1.2
* Fix serialize state  https://github.com/ClickHouse/flink-connector-clickhouse/pull/64
## 0.1.1
* Add support for Array, Map, Tuple #57
* Add support in FixedString, Date/Date32/DateTime/DateTime64, Uint8/16/32/64/128/256, Decimal, UUID
## 0.1.0
* ClickHouse Sink supports Apache Flink 1.17+
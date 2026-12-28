package org.apache.flink.connector.clickhouse.table.schema;

import org.apache.flink.table.catalog.ResolvedSchema;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/** What {@link SchemaDeriver} makes of a ClickHouse table. */
public final class DerivedSchema {

    public final ResolvedSchema flinkSchema;
    /** The columns, as {@code 'name type'}, whose values Flink rounds to the smaller scale derived for them. */
    public final List<String> roundedDecimalColumns;

    DerivedSchema(ResolvedSchema flinkSchema, List<String> roundedDecimalColumns) {
        this.flinkSchema = Objects.requireNonNull(flinkSchema, "flinkSchema");
        this.roundedDecimalColumns = Collections.unmodifiableList(new ArrayList<>(roundedDecimalColumns));
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof DerivedSchema)) {
            return false;
        }
        DerivedSchema that = (DerivedSchema) other;
        return flinkSchema.equals(that.flinkSchema) && roundedDecimalColumns.equals(that.roundedDecimalColumns);
    }

    @Override
    public int hashCode() {
        return Objects.hash(flinkSchema, roundedDecimalColumns);
    }
}

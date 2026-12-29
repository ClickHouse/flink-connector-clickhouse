package org.apache.flink.connector.clickhouse.table.catalog;

import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * A table of {@link ClickHouseCatalog}. Flink's own implementation is out of reach here:
 * {@code CatalogTable.of} ends with Flink 1.20 and {@code CatalogTable.newBuilder} starts there.
 */
final class ClickHouseCatalogTable implements CatalogTable {

    private final ResolvedSchema schema;
    private final Map<String, String> options;
    private final String unwritableReason;
    private final Throwable unwritableCause;

    /**
     * @param unwritableReason why no INSERT can write the table; null when one can
     * @param unwritableCause  the failure behind the reason, if any
     */
    ClickHouseCatalogTable(ResolvedSchema schema, Map<String, String> options, String unwritableReason,
                           Throwable unwritableCause) {
        this.schema = Objects.requireNonNull(schema, "schema");
        this.options = Collections.unmodifiableMap(new HashMap<>(options));
        this.unwritableReason = unwritableReason;
        this.unwritableCause = unwritableCause;
    }

    void checkWritable() {
        if (unwritableReason != null) {
            throw new ValidationException(unwritableReason, unwritableCause);
        }
    }

    /** Column by column, as {@code fromResolvedSchema} drops the comments. */
    @Override
    public Schema getUnresolvedSchema() {
        Schema.Builder builder = Schema.newBuilder();
        schema.getColumns().forEach(column ->
                builder.column(column.getName(), column.getDataType()).withComment(column.getComment().orElse(null)));
        return builder.build();
    }

    @Override
    public Map<String, String> getOptions() {
        return options;
    }

    @Override
    public String getComment() {
        return "";
    }

    @Override
    public boolean isPartitioned() {
        return false;
    }

    @Override
    public List<String> getPartitionKeys() {
        return Collections.emptyList();
    }

    @Override
    public CatalogBaseTable copy() {
        return this;
    }

    /** The planner's hook for {@code OPTIONS} hints. */
    @Override
    public CatalogTable copy(Map<String, String> newOptions) {
        return new ClickHouseCatalogTable(schema, newOptions, unwritableReason, unwritableCause);
    }

    @Override
    public Optional<String> getDescription() {
        return Optional.empty();
    }

    @Override
    public Optional<String> getDetailedDescription() {
        return Optional.empty();
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof ClickHouseCatalogTable)) {
            return false;
        }
        ClickHouseCatalogTable that = (ClickHouseCatalogTable) other;
        return schema.equals(that.schema) && options.equals(that.options)
                && Objects.equals(unwritableReason, that.unwritableReason);
    }

    @Override
    public int hashCode() {
        return Objects.hash(schema, options, unwritableReason);
    }
}

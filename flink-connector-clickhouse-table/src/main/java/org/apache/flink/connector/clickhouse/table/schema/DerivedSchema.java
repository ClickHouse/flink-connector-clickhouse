package org.apache.flink.connector.clickhouse.table.schema;

import org.apache.flink.table.catalog.ResolvedSchema;

import java.util.Objects;
import java.util.Optional;

/** The Flink schema {@link CatalogSchemaDeriver} derives, and why the sink cannot write the table, if it cannot. */
public final class DerivedSchema {

    public final ResolvedSchema schema;
    private final String unwritableReason;

    DerivedSchema(ResolvedSchema schema, String unwritableReason) {
        this.schema = Objects.requireNonNull(schema, "schema");
        this.unwritableReason = unwritableReason;
    }

    public Optional<String> unwritableReason() {
        return Optional.ofNullable(unwritableReason);
    }
}

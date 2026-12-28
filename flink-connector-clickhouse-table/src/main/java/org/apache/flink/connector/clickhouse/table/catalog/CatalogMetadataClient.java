package org.apache.flink.connector.clickhouse.table.catalog;

import com.clickhouse.client.api.metadata.TableSchema;

import java.util.List;
import java.util.Map;

/**
 * The connection {@link CatalogMetadataReader} reads ClickHouse through. The version modules implement it over
 * the sink factory's own planning client, so the catalog and the sink read a table identically.
 */
public interface CatalogMetadataClient {

    /** The first column of each row of {@code sql}, with {@code parameters} bound server-side. */
    List<String> queryColumn(String sql, Map<String, Object> parameters);

    /**
     * The columns of the table that {@code tableOptions} address, as the sink's planning reads them.
     * A failure keeps the client's {@code ServerException} as a cause, since its code tells a missing table.
     */
    TableSchema describe(Map<String, String> tableOptions);
}

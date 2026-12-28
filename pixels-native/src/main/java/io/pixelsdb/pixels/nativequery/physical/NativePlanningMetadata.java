/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.pixelsdb.pixels.common.exception.MetadataException;
import io.pixelsdb.pixels.common.metadata.MetadataCache;
import io.pixelsdb.pixels.common.metadata.MetadataService;
import io.pixelsdb.pixels.common.metadata.SchemaTableName;
import io.pixelsdb.pixels.planner.plan.logical.BaseTable;

/** Supplies the transaction cache required by PlanOptimizer's adaptive split path. */
final class NativePlanningMetadata
{
    private NativePlanningMetadata() { }

    static void prepare(long transId, BaseTable table, MetadataService metadata) throws MetadataException
    {
        MetadataCache cache = MetadataCache.Instance();
        cache.initCache(transId);
        SchemaTableName name = new SchemaTableName(table.getSchemaName(), table.getTableName());
        if (!cache.isTableCached(transId, name))
        {
            cache.cacheTable(transId, name, metadata.getTable(table.getSchemaName(), table.getTableName()));
        }
        if (!cache.isTableColumnsCached(transId, name))
        {
            cache.cacheTableColumns(transId, name,
                    metadata.getColumns(table.getSchemaName(), table.getTableName(), true));
        }
    }
}

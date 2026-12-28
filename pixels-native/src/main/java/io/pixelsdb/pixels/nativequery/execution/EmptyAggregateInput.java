/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.execution;

import io.pixelsdb.pixels.nativequery.converter.NativeQueryPlan;
import io.pixelsdb.pixels.planner.plan.logical.AggregatedTable;
import io.pixelsdb.pixels.executor.aggregation.FunctionType;
import io.pixelsdb.pixels.core.*;
import io.pixelsdb.pixels.core.encoding.EncodingLevel;
import java.io.IOException;

/** Empty partial state, used only when the table has no scan inputs. */
final class EmptyAggregateInput
{
    String write(NativeQueryPlan logical, NativeOutputFiles files) throws IOException
    {
        TypeDescription schema = new TypeDescription(TypeDescription.Category.STRUCT);
        String[] names = logical.getPlannerRoot().getColumnNames();
        String[] types = logical.getResultColumnTypes();
        for (int i = 0; i < names.length; i++) schema.addField(names[i], TypeDescription.fromString(types[i]));
        String path = files.allocate("empty-partial.pxl");
        try (PixelsWriter writer = PixelsWriterImpl.newBuilder().setSchema(schema)
                .setStorage(files.storage).setPath(path)
                .setPixelStride(8).setRowGroupSize(1024 * 1024).setReplication((short)1)
                .setBlockPadding(false).setEncodingLevel(EncodingLevel.EL0).setHasHiddenColumn(false).build())
        {
            io.pixelsdb.pixels.planner.plan.logical.Aggregation aggregation =
                    ((AggregatedTable) logical.getPlannerRoot()).getAggregation();
            if (aggregation.getGroupKeyColumnIds().length == 0)
            {
                io.pixelsdb.pixels.core.vector.VectorizedRowBatch batch = schema.createRowBatch(8);
                FunctionType[] functions = aggregation.getFunctionTypes();
                for (int i = 0; i < functions.length; i++)
                {
                    if (functions[i] == FunctionType.COUNT || functions[i] == FunctionType.COUNT_ALL) batch.cols[i].add(0L);
                    else batch.cols[i].addNull();
                }
                batch.size = 1;
                writer.addRowBatch(batch);
            }
        }
        return path;
    }
}

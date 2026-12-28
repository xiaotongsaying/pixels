/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.converter;

import io.pixelsdb.pixels.nativequery.support.NativeTestMetadata;
import io.pixelsdb.pixels.planner.plan.logical.AggregatedTable;
import io.pixelsdb.pixels.executor.aggregation.FunctionType;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class NativeAggregateConverterTest
{
    @Test void mapsGroupsFunctionsAndOutputOrder() throws Exception
    {
        NativeQueryPlan plan = NativeTestMetadata.entry().planPixels("demo",
                "SELECT MAX(amount) AS hi, city, COUNT(*), COUNT(amount), SUM(amount), MIN(amount) FROM orders GROUP BY city");
        AggregatedTable table = (AggregatedTable) plan.getPlannerRoot();
        assertArrayEquals(new String[]{"city", "amount"}, plan.getRootTable().getColumnNames());
        assertArrayEquals(new FunctionType[]{FunctionType.MAX, FunctionType.COUNT_ALL, FunctionType.COUNT,
                FunctionType.SUM, FunctionType.MIN}, table.getAggregation().getFunctionTypes());
        assertEquals(-1, table.getAggregation().getAggregateColumnIds()[1]);
        assertEquals(1, plan.getOutputColumns().get(0).getSourceIndex());
        assertEquals(0, plan.getOutputColumns().get(1).getSourceIndex());
        assertEquals("hi", plan.getOutputColumns().get(0).getName());
    }

    @Test void countStarAndDuplicateOutputs() throws Exception
    {
        NativeQueryPlan plan = NativeTestMetadata.entry().planPixels("demo", "SELECT COUNT(*) AS a, COUNT(*) AS b FROM orders");
        assertTrue(plan.getPlannerRoot() instanceof AggregatedTable);
        assertEquals(2, plan.getOutputColumns().size());
    }
}

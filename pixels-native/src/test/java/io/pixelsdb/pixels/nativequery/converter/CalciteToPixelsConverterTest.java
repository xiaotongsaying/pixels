/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.converter;

import io.pixelsdb.pixels.nativequery.api.NativeQueryEntry;
import io.pixelsdb.pixels.nativequery.support.NativeTestMetadata;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class CalciteToPixelsConverterTest
{
    private NativeQueryEntry entry;

    @BeforeEach
    void setUp() throws Exception
    {
        entry = NativeTestMetadata.entry();
    }

    @Test
    void mapsReorderedColumnsAndAliases() throws Exception
    {
        NativeQueryPlan plan = entry.planPixels("demo", "SELECT amount AS total, city FROM orders");
        assertEquals("demo", plan.getRootTable().getSchemaName());
        assertEquals("orders", plan.getRootTable().getTableName());
        assertArrayEquals(new String[]{"city", "amount"}, plan.getRootTable().getColumnNames());
        assertEquals(Arrays.asList("total", "city"), names(plan));
        assertEquals(1, plan.getOutputColumns().get(0).getSourceIndex());
        assertEquals(0, plan.getOutputColumns().get(1).getSourceIndex());
        assertEquals("BIGINT", plan.getOutputColumns().get(0).getType().getSqlTypeName().name());
        assertTrue(plan.getRootTable().getFilter().isEmpty());
    }

    @Test
    void preservesDeclaredLengthAndNullableTypes() throws Exception
    {
        NativeQueryPlan plan = entry.planPixels("demo", "SELECT city, amount FROM orders");
        assertEquals(16, plan.getOutputColumns().get(0).getType().getPrecision());
        assertTrue(plan.getOutputColumns().get(0).getType().isNullable());
        assertTrue(plan.getOutputColumns().get(1).getType().isNullable());
    }

    @Test
    void readsRepeatedColumnsOnlyOnce() throws Exception
    {
        NativeQueryPlan plan = entry.planPixels("demo", "SELECT amount AS a, amount AS b FROM orders");
        assertArrayEquals(new String[]{"amount"}, plan.getRootTable().getColumnNames());
        assertEquals(Arrays.asList("a", "b"), names(plan));
        assertTrue(plan.getOutputColumns().stream().allMatch(column -> column.getSourceIndex() == 0));
    }

    @Test
    void supportsStar() throws Exception
    {
        NativeQueryPlan plan = entry.planPixels("demo", "SELECT * FROM demo.orders");
        assertArrayEquals(new String[]{"city", "amount", "id"}, plan.getRootTable().getColumnNames());
        assertEquals(Arrays.asList("city", "amount", "id"), names(plan));
    }

    @Test
    void composesProjectionBindingsAcrossDerivedTable() throws Exception
    {
        NativeQueryPlan plan = entry.planPixels("demo",
                "SELECT q.a AS total FROM (SELECT amount AS a, city AS c FROM orders) q");
        assertArrayEquals(new String[]{"amount"}, plan.getRootTable().getColumnNames());
        assertEquals(Arrays.asList("total"), names(plan));
        assertEquals(0, plan.getOutputColumns().get(0).getSourceIndex());
    }

    @Test
    void preservesDuplicateSqlLabels() throws Exception
    {
        NativeQueryPlan plan = entry.planPixels("demo", "SELECT amount AS v, city AS v FROM orders");
        assertEquals(Arrays.asList("v", "v"), names(plan));
    }

    private static java.util.List<String> names(NativeQueryPlan plan)
    {
        return plan.getOutputColumns().stream().map(NativeQueryPlan.OutputColumn::getName)
                .collect(Collectors.toList());
    }
}

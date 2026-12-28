/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.api;

import io.pixelsdb.pixels.common.metadata.MetadataService;
import io.pixelsdb.pixels.common.metadata.domain.Column;
import io.pixelsdb.pixels.common.metadata.domain.Table;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.sql.parser.SqlParseException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class NativeQueryEntryTest
{
    private NativeQueryEntry entry;

    @BeforeEach
    void setUp() throws Exception
    {
        MetadataService metadata = mock(MetadataService.class);
        Table table = new Table();
        table.setName("orders");
        Column city = new Column();
        city.setName("city");
        city.setType("varchar(16)");
        Column amount = new Column();
        amount.setName("amount");
        amount.setType("bigint");
        when(metadata.getTables("demo")).thenReturn(Collections.singletonList(table));
        when(metadata.getColumns("demo", "orders", false)).thenReturn(Arrays.asList(city, amount));
        when(metadata.getTable("demo", "orders")).thenReturn(table);
        entry = new NativeQueryEntry(metadata);
    }

    @Test
    void preservesProjectionOrderAndAliases() throws Exception
    {
        RelNode plan = entry.planLogical("demo", "SELECT amount AS total, city FROM orders;");
        assertEquals(Arrays.asList("total", "city"), plan.getRowType().getFieldNames());
        assertEquals("BIGINT", plan.getRowType().getFieldList().get(0).getType().getSqlTypeName().name());
        assertTrue(RelOptUtil.toString(plan).contains("LogicalTableScan"));
        assertFalse(RelOptUtil.toString(plan).contains("Enumerable"));
    }

    @Test
    void exposesAggregateAndFilterInLogicalPlan() throws Exception
    {
        RelNode plan = entry.planLogical("demo",
                "SELECT city, SUM(amount) AS total FROM orders WHERE amount > 10 GROUP BY city");
        String text = RelOptUtil.toString(plan);
        assertTrue(text.contains("LogicalAggregate"));
        assertTrue(text.contains("LogicalFilter"));
    }

    @Test
    void plansGlobalCountWithoutClaimingExecutionSupport() throws Exception
    {
        RelNode plan = entry.planLogical("demo", "SELECT COUNT(*) AS n FROM orders");
        assertEquals(Collections.singletonList("n"), plan.getRowType().getFieldNames());
        assertTrue(RelOptUtil.toString(plan).contains("COUNT()"));
    }

    @Test
    void preservesConstantAliasAndIsolatesRequests() throws Exception
    {
        assertEquals(Collections.singletonList("answer"),
                entry.planLogical("demo", "SELECT 1 AS answer").getRowType().getFieldNames());
        entry.planLogical("demo", "SELECT amount FROM orders");
        assertEquals(Collections.singletonList("city"),
                entry.planLogical("demo", "SELECT city FROM orders").getRowType().getFieldNames());
    }

    @Test
    void resolvesIdentifiersCaseInsensitively() throws Exception
    {
        assertEquals(Collections.singletonList("total"),
                entry.planLogical("demo", "SELECT AMOUNT AS total FROM ORDERS").getRowType().getFieldNames());
    }

    @Test
    void doesNotRewriteNullableColumnCountToCountStar() throws Exception
    {
        String plan = RelOptUtil.toString(entry.planLogical("demo", "SELECT COUNT(amount) FROM orders"));
        assertTrue(plan.contains("COUNT($"));
    }

    @Test
    void rejectsUnknownColumn()
    {
        assertThrows(RuntimeException.class,
                () -> entry.planLogical("demo", "SELECT missing FROM orders"));
    }

    @Test
    void rejectsMalformedSqlAndMultipleStatements()
    {
        assertThrows(SqlParseException.class, () -> entry.planLogical("demo", "SELECT FROM"));
        assertThrows(SqlParseException.class, () -> entry.planLogical("demo", "SELECT 1; SELECT 2"));
    }

    @Test
    void rejectsWritesAndBlankInputs()
    {
        assertThrows(UnsupportedOperationException.class, () -> entry.planLogical("demo", "DELETE FROM orders"));
        assertThrows(IllegalArgumentException.class, () -> entry.planLogical(" ", "SELECT 1"));
        assertThrows(IllegalArgumentException.class, () -> entry.planLogical("demo", ";"));
    }
}

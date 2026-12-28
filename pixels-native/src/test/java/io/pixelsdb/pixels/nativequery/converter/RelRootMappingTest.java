/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.converter;

import io.pixelsdb.pixels.nativequery.support.NativeTestMetadata;

import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.util.Pair;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;

class RelRootMappingTest
{
    @Test
    void followsSqlRootMappingInsteadOfPhysicalFieldOrder() throws Exception
    {
        RelNode scan = NativeTestMetadata.entry().planLogical("demo", "SELECT * FROM orders");
        RelDataType rowType = scan.getCluster().getTypeFactory().builder()
                .add("total", scan.getRowType().getFieldList().get(1).getType())
                .add("place", scan.getRowType().getFieldList().get(0).getType()).build();
        RelRoot root = new RelRoot(scan, rowType, SqlKind.SELECT,
                Arrays.asList(Pair.of(1, "total"), Pair.of(0, "place")),
                RelCollations.EMPTY, Collections.emptyList());
        NativeQueryPlan plan = new CalciteToPixelsConverter().convert(root);
        assertArrayEquals(new String[]{"city", "amount"}, plan.getRootTable().getColumnNames());
        assertEquals("total", plan.getOutputColumns().get(0).getName());
        assertEquals(1, plan.getOutputColumns().get(0).getSourceIndex());
        assertEquals("place", plan.getOutputColumns().get(1).getName());
        assertEquals(0, plan.getOutputColumns().get(1).getSourceIndex());
        assertThrows(UnsupportedOperationException.class, () -> plan.getOutputColumns().clear());
    }
}

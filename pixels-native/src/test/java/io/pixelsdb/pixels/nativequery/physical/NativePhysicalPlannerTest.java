/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.pixelsdb.pixels.nativequery.converter.NativeQueryPlan;

import io.pixelsdb.pixels.common.transaction.TransContext;
import io.pixelsdb.pixels.common.metadata.MetadataCache;
import io.pixelsdb.pixels.common.metadata.SchemaTableName;
import io.pixelsdb.pixels.common.layout.IndexFactory;
import io.pixelsdb.pixels.common.utils.ConfigFactory;
import io.pixelsdb.pixels.planner.plan.physical.domain.InputInfo;
import io.pixelsdb.pixels.planner.plan.physical.input.ScanInput;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class NativePhysicalPlannerTest
{
    private final Map<String, String> saved = new LinkedHashMap<>();
    private PhysicalPlanFixture fixture;

    @BeforeEach
    void setUp() throws Exception
    {
        configure("fixed.split.size", "1");
        configure("projection.read.enabled", "false");
        configure("executor.ordered.layout.enabled", "false");
        configure("executor.compact.layout.enabled", "true");
        fixture = new PhysicalPlanFixture();
    }

    private void configure(String key, String value)
    {
        saved.putIfAbsent(key, ConfigFactory.Instance().getProperty(key));
        ConfigFactory.Instance().addProperty(key, value);
    }

    @AfterEach
    void restoreConfig()
    {
        saved.forEach((key, value) -> ConfigFactory.Instance().addProperty(key, value));
        MetadataCache.Instance().dropCache(77);
        IndexFactory.Instance().dropSplitsIndex("demo", "orders");
    }

    @Test
    void buildsRealScanOperatorsAndPreservesOutputMapping() throws Exception
    {
        NativePhysicalPlan plan = fixture.planner.plan(fixture.logical(), fixture.transaction);
        assertEquals(77, plan.getTransId());
        assertEquals(88, plan.getTimestamp());
        assertEquals(1, plan.getLogicalPlan().getOutputColumns().get(0).getSourceIndex());
        int ranges = 0;
        for (ScanInput input : plan.getScanInputs())
        {
            assertArrayEquals(new String[]{"city", "amount"}, input.getTableInfo().getColumnsToRead());
            assertEquals(77, input.getTransId());
            assertEquals(88, input.getTimestamp());
            assertFalse(input.isPartialAggregationPresent());
            assertTrue(input.getOutput().getPath().contains("/77/demo/orders/"));
            for (io.pixelsdb.pixels.planner.plan.physical.domain.InputSplit split : input.getTableInfo().getInputSplits())
            {
                for (InputInfo info : split.getInputInfos())
                {
                    assertTrue(info.getPath().startsWith("file:///tmp/native-physical-fixture/part-"));
                    assertTrue(info.getRgStart() == 0 || info.getRgStart() == 1);
                    assertEquals(1, info.getRgLength());
                    ranges++;
                }
            }
        }
        assertEquals(10, ranges);
        int parallelism = Integer.parseInt(ConfigFactory.Instance().getProperty("executor.intra.worker.parallelism"));
        assertEquals((10 + parallelism - 1) / parallelism, plan.getScanInputs().size());
        assertTrue(plan.explain().contains("ScanBatchOperator"));
    }

    @Test
    void rejectsEmptyPlansInsteadOfFabricatingScanInputs() throws Exception
    {
        when(fixture.metadata.getRegularFiles(7)).thenReturn(Collections.emptyList());
        UnsupportedOperationException error = assertThrows(UnsupportedOperationException.class,
                () -> fixture.planner.plan(fixture.logical(), fixture.transaction));
        assertTrue(error.getMessage().contains("registered files"));
    }

    @Test
    void rejectsWriteTransactionsAndDisabledPaths() throws Exception
    {
        TransContext write = new TransContext(1, 2, System.currentTimeMillis(), 60000, false);
        NativeQueryPlan logical = fixture.logical();
        assertThrows(IllegalArgumentException.class, () -> fixture.planner.plan(logical, write));
        ConfigFactory.Instance().addProperty("executor.compact.layout.enabled", "false");
        assertThrows(IllegalArgumentException.class, () -> fixture.planner.plan(logical, fixture.transaction));
    }

    @Test
    void adaptiveSplitsPopulateAndReuseCallerTransactionCache() throws Exception
    {
        configure("fixed.split.size", "-1");
        NativeQueryPlan logical = fixture.logical();
        MetadataCache cache = MetadataCache.Instance();
        SchemaTableName name = new SchemaTableName("demo", "orders");
        assertTrue(fixture.planner.plan(logical, fixture.transaction).explain().contains("ScanBatchOperator"));
        assertSame(fixture.metadata.getTable("demo", "orders"), cache.getTable(77, name));
        java.util.List<io.pixelsdb.pixels.common.metadata.domain.Column> columns = cache.getTableColumns(77, name);
        assertNotNull(columns);
        assertEquals(3, columns.size());
        assertSame(fixture.metadata.getColumns("demo", "orders", true).get(0), columns.get(0));
        assertEquals(io.pixelsdb.pixels.daemon.TransProto.TransStatus.PENDING, fixture.transaction.getStatus());
        fixture.planner.plan(logical, fixture.transaction);
        assertSame(columns, cache.getTableColumns(77, name));
    }

    @Test
    void commitsExplainAndRollsBackOnPlanningFailure() throws Exception
    {
        io.pixelsdb.pixels.common.transaction.TransService transactions =
                mock(io.pixelsdb.pixels.common.transaction.TransService.class);
        when(transactions.beginTrans(true)).thenReturn(fixture.transaction);
        when(transactions.commitTrans(77, true)).thenReturn(true);
        when(transactions.rollbackTrans(77, true)).thenReturn(true);
        assertTrue(fixture.planner.explain(fixture.logical(), transactions).contains("ScanBatchOperator"));
        verify(transactions).commitTrans(77, true);
        assertThrows(NullPointerException.class, () -> MetadataCache.Instance().isTableCached(77,
                new SchemaTableName("demo", "orders")));
        when(fixture.metadata.getRegularFiles(7)).thenReturn(Collections.emptyList());
        assertThrows(UnsupportedOperationException.class, () -> fixture.planner.explain(fixture.logical(), transactions));
        verify(transactions).rollbackTrans(77, true);
        assertThrows(NullPointerException.class, () -> MetadataCache.Instance().isTableCached(77,
                new SchemaTableName("demo", "orders")));
    }
}

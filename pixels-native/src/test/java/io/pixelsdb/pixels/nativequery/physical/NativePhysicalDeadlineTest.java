/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.grpc.Context;
import io.grpc.Status;
import io.pixelsdb.pixels.common.exception.MetadataException;
import io.pixelsdb.pixels.common.metadata.MetadataCache;
import io.pixelsdb.pixels.common.metadata.SchemaTableName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class NativePhysicalDeadlineTest
{
    @Test
    void boundsBeginTransactionAndRestoresCallingContext() throws Exception
    {
        PhysicalPlanFixture fixture = new PhysicalPlanFixture();
        Context original = Context.current();
        try (StallingPlanningRpcServer rpc = new StallingPlanningRpcServer())
        {
            rpc.stallBegin = true;
            NativePhysicalPlanner planner = new NativePhysicalPlanner(fixture.metadata, 1000, 1500);
            Exception failure = assertThrows(Exception.class, () -> planner.explain(fixture.logical(), rpc.transactions));
            assertDeadline(failure);
            assertEquals(0, rpc.rollbacks.get());
        }
        assertSame(original, Context.current());
    }

    @Test
    void metadataTimeoutStillAllowsRollbackWithFreshBudget() throws Exception
    {
        PhysicalPlanFixture fixture = new PhysicalPlanFixture();
        try (StallingPlanningRpcServer rpc = new StallingPlanningRpcServer())
        {
            rpc.beginDelayMillis = 300;
            NativePhysicalPlanner planner = new NativePhysicalPlanner(rpc.metadata, 1000, 1500);
            MetadataException failure = assertThrows(MetadataException.class,
                    () -> planner.explain(fixture.logical(), rpc.transactions));
            assertDeadline(failure);
            assertEquals(1, rpc.metadataCalls.get());
            assertTrue(rpc.metadataBudgetMillis.get() < 850, "planning reset the budget after beginTrans");
            assertEquals(1, rpc.rollbacks.get());
            assertTrue(rpc.rollbackBudgetMillis.get() > 500, "rollback inherited the expired planning deadline");
            assertCacheDropped(rpc.transId);
        }
    }

    @Test
    void commitTimeoutAlsoAttemptsRollback() throws Exception
    {
        PhysicalPlanFixture fixture = new PhysicalPlanFixture();
        try (StallingPlanningRpcServer rpc = new StallingPlanningRpcServer())
        {
            rpc.stallCommit = true;
            NativePhysicalPlanner planner = new NativePhysicalPlanner(fixture.metadata, 1000, 1500);
            Exception failure = assertThrows(Exception.class, () -> planner.explain(fixture.logical(), rpc.transactions));
            assertDeadline(failure);
            assertEquals(1, rpc.rollbacks.get());
            assertCacheDropped(rpc.transId);
        }
    }

    @Test
    void boundsRollbackAndPreservesPrimaryFailure() throws Exception
    {
        PhysicalPlanFixture fixture = new PhysicalPlanFixture();
        Context original = Context.current();
        try (StallingPlanningRpcServer rpc = new StallingPlanningRpcServer())
        {
            rpc.stallRollback = true;
            NativePhysicalPlanner planner = new NativePhysicalPlanner(rpc.metadata, 1000, 400);
            long started = System.nanoTime();
            MetadataException failure = assertThrows(MetadataException.class,
                    () -> planner.explain(fixture.logical(), rpc.transactions));
            assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < 4000);
            assertDeadline(failure);
            assertEquals(1, failure.getSuppressed().length);
            assertDeadline(failure.getSuppressed()[0]);
            assertEquals(1, rpc.rollbacks.get());
            assertCacheDropped(rpc.transId);
            // The server outcome was unknown at timeout; finish only this test's local context.
            rpc.stallRollback = false;
            try (NativeRpcDeadline ignored = new NativeRpcDeadline(1500))
            {
                rpc.transactions.rollbackTrans(rpc.transId, true);
            }
        }
        assertSame(original, Context.current());
    }

    @Test
    void callerOwnedPlanTimesOutWithoutEndingItsTransaction() throws Exception
    {
        PhysicalPlanFixture fixture = new PhysicalPlanFixture();
        Context original = Context.current();
        try (StallingPlanningRpcServer rpc = new StallingPlanningRpcServer())
        {
            NativePhysicalPlanner planner = new NativePhysicalPlanner(rpc.metadata, 1000, 1500);
            MetadataException failure = assertThrows(MetadataException.class,
                    () -> planner.plan(fixture.logical(), fixture.transaction));
            assertDeadline(failure);
            assertEquals(0, rpc.rollbacks.get());
            assertEquals(io.pixelsdb.pixels.daemon.TransProto.TransStatus.PENDING, fixture.transaction.getStatus());
        }
        finally
        {
            MetadataCache.Instance().dropCache(fixture.transaction.getTransId());
        }
        assertSame(original, Context.current());
    }

    private static void assertDeadline(Throwable failure)
    {
        assertEquals(Status.Code.DEADLINE_EXCEEDED, Status.fromThrowable(failure).getCode());
    }

    private static void assertCacheDropped(long transId)
    {
        assertThrows(NullPointerException.class, () -> MetadataCache.Instance()
                .isTableCached(transId, new SchemaTableName("demo", "orders")));
    }
}

/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.server.coordinator;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.pixelsdb.pixels.common.task.Task;
import io.pixelsdb.pixels.nativequery.physical.NativeRpcDeadline;
import io.pixelsdb.pixels.planner.coordinate.*;
import io.pixelsdb.pixels.planner.plan.physical.ScanBatchOperator;
import io.pixelsdb.pixels.planner.plan.physical.input.ScanInput;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.io.IOException;
import java.net.InetSocketAddress;

import static java.util.Collections.singletonList;
import static org.junit.jupiter.api.Assertions.*;

class WorkerCoordinateHostTest
{
    @Test
    void ownershipIsExplicitWithLegacyCompatibility()
    {
        assertTrue(WorkerCoordinateHost.ownsListener(null, "batch"));
        assertFalse(WorkerCoordinateHost.ownsListener(null, "stream"));
        assertTrue(WorkerCoordinateHost.ownsListener("pixels-server", "stream"));
        assertFalse(WorkerCoordinateHost.ownsListener("trino", "batch"));
        assertThrows(IllegalArgumentException.class, () -> WorkerCoordinateHost.ownsListener("bad", "batch"));
    }

    @Test
    void springOwnsOneListenerAndReleasesPort() throws Exception
    {
        WorkerCoordinateHost host = new WorkerCoordinateHost(new InetSocketAddress("127.0.0.1", 0));
        WorkerCoordinateHost contender;
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext())
        {
            context.registerBean(WorkerCoordinateHost.class, () -> host);
            context.refresh();
            int port = host.port();
            assertTrue(port > 0);
            host.start();
            assertEquals(port, host.port());
            contender = new WorkerCoordinateHost(new InetSocketAddress("127.0.0.1", port));
            assertThrows(IOException.class, contender::start);
            host.checkReady();
            checkWorkerRpc(port);
        }
        assertThrows(IllegalStateException.class, host::checkReady);
        try
        {
            contender.start();
            contender.checkReady();
        }
        finally
        {
            contender.shutdown();
            contender.shutdown();
        }
    }

    private void checkWorkerRpc(int port) throws Exception
    {
        long transId = 910022L;
        // A synthetic queued stage exercises the pull protocol independently of native batch push.
        ScanBatchOperator root = new ScanBatchOperator("fixture", singletonList(new ScanInput()))
        {
            @Override
            public void initPlanCoordinator(PlanCoordinator plan, int parent, boolean wide)
            {
                int stage = plan.assignStageId();
                plan.addStageCoordinator(new StageCoordinator(stage, singletonList(new Task(7, "fixture"))),
                        new StageDependency(stage, parent, wide));
            }
        };
        PlanCoordinator plan = PlanCoordinatorFactory.Instance().createPlanCoordinator(transId, root);
        WorkerCoordinateService client = new WorkerCoordinateService("127.0.0.1", port);
        try (NativeRpcDeadline ignored = new NativeRpcDeadline(5000))
        {
            StatusRuntimeException error = assertThrows(StatusRuntimeException.class,
                    () -> client.registerWorker(new CFWorkerInfo("127.0.0.1", 1, transId, 99, "scan", null)));
            assertEquals(Status.Code.NOT_FOUND, error.getStatus().getCode());
            long id = client.registerWorker(new CFWorkerInfo("127.0.0.1", 1, transId, 0, "scan", null)).getWorkerId();
            assertTrue(client.extendLease(id) > 0);
            TaskBatch batch = client.getTasksToExecute(id);
            assertEquals(1, batch.getTasks().size());
            TaskInfo task = batch.getTasks().get(0);
            assertEquals("fixture", task.getPayload());
            task.setSuccess(true);
            client.completeTasks(id, batch.getTasks());
            assertTrue(client.getTasksToExecute(id).isEndOfTasks());
            client.terminateWorker(id);
            assertFalse(CFWorkerManager.Instance().getCFWorker(id).isAlive());
            PlanCoordinatorFactory.Instance().removePlan(plan);
            assertNull(CFWorkerManager.Instance().getCFWorker(id));
            StatusRuntimeException late = assertThrows(StatusRuntimeException.class, () -> client.extendLease(id));
            assertEquals(Status.Code.NOT_FOUND, late.getStatus().getCode());
        }
        finally
        {
            PlanCoordinatorFactory.Instance().removePlan(plan);
            client.shutdown();
        }
    }
}

/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.pixelsdb.pixels.common.turbo.*;
import io.pixelsdb.pixels.planner.coordinate.*;
import io.pixelsdb.pixels.planner.plan.physical.*;
import io.pixelsdb.pixels.planner.plan.physical.input.ScanInput;
import io.pixelsdb.pixels.planner.plan.physical.output.ScanOutput;
import org.junit.jupiter.api.*;

import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class QueuedBatchTest
{
    private static final long ID = 900022L;
    private final PlanCoordinatorFactory plans = PlanCoordinatorFactory.Instance();
    private final WorkerCoordinateServer server = new WorkerCoordinateServer(new InetSocketAddress("127.0.0.1", 0));
    private final InvokerFactory factory = mock(InvokerFactory.class);
    private final BatchWorkerInvoker invoker = mock(BatchWorkerInvoker.class);
    private final ExecutorService workers = Executors.newFixedThreadPool(2);
    private ScanBatchOperator root;

    @BeforeEach void start() throws Exception
    {
        server.start();
        List<ScanInput> tasks = new ArrayList<>();
        for (int i = 0; i < 7; i++)
        {
            ScanInput input = new ScanInput();
            input.setTransId(ID);
            input.setTimestamp(i);
            tasks.add(input);
        }
        root = new ScanBatchOperator("scan", tasks);
        when(factory.getInvoker(WorkerType.SCAN)).thenReturn(invoker);
    }

    @AfterEach void stop()
    {
        workers.shutdownNow();
        server.shutdown();
        assertNull(plans.getPlanCoordinator(ID));
    }

    private QueuedBatch open(int parallelism, long timeout, Runnable check)
    {
        return new QueuedBatch(ID, root, factory, new QueuedBatch.Settings(
                new InetSocketAddress("127.0.0.1", server.getPort()), parallelism, timeout), check);
    }

    private void launch(Function<Input, Output> handler)
    {
        when(invoker.launch(any())).thenAnswer(call -> {
            BatchWorker worker = call.getArgument(0);
            return CompletableFuture.runAsync(() -> worker.run(handler), workers);
        });
    }

    private Output success(Input input)
    {
        ScanOutput output = new ScanOutput();
        output.setSuccessful(true);
        output.setRequestId(Long.toString(input.getTimestamp()));
        return output;
    }

    @Test void claimsSevenTasksExactlyOnceWithTwoWorkersAndRestoresOrder()
    {
        Set<Long> seen = ConcurrentHashMap.newKeySet();
        CountDownLatch second = new CountDownLatch(1);
        launch(input -> {
            assertTrue(seen.add(input.getTimestamp()));
            if (input.getTimestamp() == 0)
            {
                try { assertTrue(second.await(5, TimeUnit.SECONDS)); }
                catch (InterruptedException e) { throw new AssertionError(e); }
            }
            else second.countDown();
            return success(input);
        });
        List<Long> ids = new ArrayList<>();
        try (QueuedBatch ignored = open(2, 15000, () -> {}))
        {
            PlanCoordinator plan = plans.getPlanCoordinator(ID);
            assertThrows(IllegalStateException.class, () -> open(1, 1000, () -> {}));
            assertSame(plan, plans.getPlanCoordinator(ID));
            CompletableFuture<? extends Output>[] outputs = root.execute().join();
            for (int i = 0; i < 7; i++) assertEquals(Integer.toString(i), outputs[i].join().getRequestId());
            assertEquals(7, seen.size());
            plan.getStageCoordinator(0).getWorkers().forEach(worker -> ids.add(worker.getWorkerId()));
        }
        assertEquals(2, ids.size());
        ids.forEach(id -> assertNull(CFWorkerManager.Instance().getCFWorker(id)));
    }

    @Test void cancellationStopsPollingAndReleasesThePlan()
    {
        AtomicInteger calls = new AtomicInteger();
        launch(input -> {
            calls.incrementAndGet();
            return success(input);
        });
        try (QueuedBatch ignored = open(1, 15000, () -> {
            if (calls.get() > 0) throw new CancellationException("cancelled");
        }))
        {
            CompletionException error = assertThrows(CompletionException.class, () -> root.execute().join());
            assertTrue(error.getCause() instanceof CancellationException);
            assertEquals(1, calls.get());
        }
    }

    @Test void expiredBudgetPreventsDispatch() throws Exception
    {
        try (QueuedBatch ignored = open(1, 10, () -> {}))
        {
            Thread.sleep(30);
            CompletionException error = assertThrows(CompletionException.class, () -> root.execute().join());
            assertTrue(error.getCause() instanceof TimeoutException);
            verify(invoker, never()).launch(any());
        }
    }

    @Test void heartbeatsKeepLongTasksAlive()
    {
        launch(input -> {
            if (input.getTimestamp() == 0)
            {
                try { Thread.sleep(11000); }
                catch (InterruptedException e) { throw new AssertionError(e); }
            }
            return success(input);
        });
        try (QueuedBatch ignored = open(1, 25000, () -> {}))
        {
            assertEquals(7, root.execute().join().length);
            assertTrue(plans.getPlanCoordinator(ID).getStageCoordinator(0).allTasksSucceeded());
        }
    }

    @Test void stalledRegistrationHasABoundedWait() throws Exception
    {
        PlanCoordinatorFactory registry = PlanCoordinatorFactory.Instance();
        io.grpc.Server stalled = io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
                .forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new io.pixelsdb.pixels.turbo.WorkerCoordinateServiceGrpc.WorkerCoordinateServiceImplBase()
                {
                    @Override public void registerWorker(
                            io.pixelsdb.pixels.turbo.TurboProto.RegisterWorkerRequest request,
                            io.grpc.stub.StreamObserver<io.pixelsdb.pixels.turbo.TurboProto.RegisterWorkerResponse> out)
                    {
                        // Deliberately omit a reply.
                    }
                }).build().start();
        launch(this::success);
        try (QueuedBatch ignored = new QueuedBatch(ID, root, factory, new QueuedBatch.Settings(
                new InetSocketAddress("127.0.0.1", stalled.getPort()), 1, 500), () -> {}))
        {
            assertNotNull(registry.getPlanCoordinator(ID));
            CompletionException error = assertThrows(CompletionException.class, () -> root.execute().join());
            assertEquals(io.grpc.Status.Code.DEADLINE_EXCEEDED,
                    io.grpc.Status.fromThrowable(error).getCode());
        }
        finally { stalled.shutdownNow(); }
    }

    @Test void launchFailureWaitsForAnAlreadyStartedWorker()
    {
        AtomicBoolean drained = new AtomicBoolean();
        when(invoker.launch(any())).thenAnswer(call -> CompletableFuture.runAsync(() -> {
            try { Thread.sleep(60); }
            catch (InterruptedException e) { throw new AssertionError(e); }
            drained.set(true);
        }, workers)).thenThrow(new IllegalStateException("failed second launch"));
        try (QueuedBatch ignored = open(2, 5000, () -> {}))
        {
            assertThrows(CompletionException.class, () -> root.execute().join());
            assertTrue(drained.get());
        }
    }
}

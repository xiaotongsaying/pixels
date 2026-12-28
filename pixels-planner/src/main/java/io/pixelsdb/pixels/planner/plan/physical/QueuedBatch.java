/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.planner.plan.physical;

import io.pixelsdb.pixels.common.turbo.*;
import io.pixelsdb.pixels.common.utils.ConfigFactory;
import io.pixelsdb.pixels.planner.coordinate.*;
import org.apache.logging.log4j.LogManager;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

/** One local batch plan, published after binding output paths and removed after all workers settle. */
public final class QueuedBatch extends BatchStage implements AutoCloseable
{
    public static final class Settings
    {
        final InetSocketAddress endpoint;
        final int workers;
        final long timeoutMs;

        public Settings(InetSocketAddress endpoint, int workers, long timeoutMs)
        {
            if (endpoint == null || endpoint.getPort() == 0 || workers < 1 || workers > 64 || timeoutMs <= 0)
                throw new IllegalArgumentException("Invalid batch endpoint, worker count or timeout");
            this.endpoint = endpoint;
            this.workers = workers;
            this.timeoutMs = timeoutMs;
        }
    }

    final PlanCoordinator plan;
    final WorkerCoordinateService rpc;
    final ScheduledExecutorService timer;
    final Settings settings;
    final long heartbeatMs;
    private final Runnable checkCancellation;
    private final long start = System.nanoTime();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final InvokerFactory invokers;
    private final BatchQueue scan;
    private final BatchQueue aggregate;

    public QueuedBatch(long id, Operator root, InvokerFactory factory, Settings settings, Runnable checkCancellation)
    {
        super(() -> factory, true);
        this.settings = settings;
        this.checkCancellation = checkCancellation;
        this.invokers = factory;
        this.plan = new PlanCoordinator(id);
        long lease = Long.parseLong(ConfigFactory.Instance().getProperty("executor.worker.lease.period.ms"));
        if (lease < 3) throw new IllegalArgumentException("Worker lease too short");
        heartbeatMs = lease / 3;

        // The stream initializer splits inputs in-place. Each batch task owns one complete input.
        if (root instanceof AggregationBatchOperator)
        {
            AggregationBatchOperator operator = (AggregationBatchOperator) root;
            aggregate = new BatchQueue(plan, WorkerType.AGGREGATION, operator.getFinalAggrInputs(), -1);
            scan = operator.getScanInputs().isEmpty() ? null :
                    new BatchQueue(plan, WorkerType.SCAN, operator.getScanInputs(), aggregate.stage.getStageId());
        }
        else
        {
            aggregate = null;
            scan = new BatchQueue(plan, WorkerType.SCAN, ((ScanBatchOperator) root).getScanInputs(), -1);
        }

        rpc = new WorkerCoordinateService(settings.endpoint.getHostString(), settings.endpoint.getPort(),
                Math.min(5000, Math.min(settings.timeoutMs, heartbeatMs)));
        timer = Executors.newScheduledThreadPool(Math.min(settings.workers, 4), task -> {
            Thread thread = new Thread(task, "pixels-batch-lease");
            thread.setDaemon(true);
            return thread;
        });
        try
        {
            PlanCoordinatorFactory.Instance().registerPlan(plan);
            if (aggregate == null) ((ScanBatchOperator) root).useQueuedStage(this);
            else ((AggregationBatchOperator) root).useQueuedStage(this);
        }
        catch (RuntimeException | Error e)
        {
            close();
            throw e;
        }
    }

    void fail(Throwable cause) { failure.compareAndSet(null, cause); }

    void check()
    {
        Throwable first = failure.get();
        if (first != null) throw new CompletionException(first);
        checkCancellation.run();
        if (System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(settings.timeoutMs))
            throw new CompletionException(new TimeoutException("Batch execution timed out"));
    }

    @Override
    CompletableFuture<? extends Output>[] run(WorkerType type, List<? extends Input> inputs)
    {
        check();
        BatchQueue queue = type == WorkerType.SCAN ? scan : aggregate;
        if (queue == null || queue.inputs != inputs || queue.type != type)
            throw new IllegalStateException("Unexpected batch stage");
        if (queue == aggregate && scan != null && !scan.stage.allTasksSucceeded())
            throw new IllegalStateException("Incomplete partial aggregation");

        Invoker invoker = invokers.getInvoker(type);
        if (!(invoker instanceof BatchWorkerInvoker))
            throw new IllegalStateException("Platform cannot launch pull workers for " + type);

        int count = Math.min(settings.workers, inputs.size());
        CompletableFuture<?>[] workers = new CompletableFuture<?>[count];
        queue.stage.openBatch();
        int started = 0;
        try
        {
            for (; started < count; started++)
            {
                check();
                workers[started] = java.util.Objects.requireNonNull(
                        ((BatchWorkerInvoker) invoker).launch(new BatchWorker(this, queue)));
            }
        }
        catch (RuntimeException | Error e)
        {
            fail(e);
        }
        // Join even on partial launch or failure. Files may still be open on other workers.
        for (int i = 0; i < started; i++)
        {
            try { workers[i].join(); }
            catch (CompletionException | CancellationException e) { fail(e); }
        }
        check();
        if (!queue.stage.allTasksSucceeded())
            throw new IllegalStateException("Incomplete batch stage " + queue.stage.getStageId());
        LogManager.getLogger(QueuedBatch.class).info(
                "Queued batch trans={} stage={} type={} tasks={} workers={} completed",
                plan.getTransId(), queue.stage.getStageId(), type, inputs.size(), count);
        return queue.results();
    }

    @Override
    public void close()
    {
        timer.shutdownNow();
        try { rpc.shutdown(); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        finally { PlanCoordinatorFactory.Instance().removePlan(plan); }
    }
}

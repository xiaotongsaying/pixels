/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.planner.plan.physical;

import io.pixelsdb.pixels.common.turbo.Input;
import io.pixelsdb.pixels.common.turbo.Output;
import io.pixelsdb.pixels.planner.coordinate.*;

import java.util.concurrent.*;
import java.util.function.Function;

/** A local platform worker runs this loop on its own executor thread. */
public final class BatchWorker
{
    private final QueuedBatch batch;
    private final BatchQueue queue;
    private long id;
    private boolean stopped;

    BatchWorker(QueuedBatch batch, BatchQueue queue)
    {
        this.batch = batch;
        this.queue = queue;
    }

    public void run(Function<Input, Output> handler)
    {
        try
        {
            batch.check();
            CFWorkerInfo info = new CFWorkerInfo("127.0.0.1", 0, batch.plan.getTransId(),
                    queue.stage.getStageId(), queue.key, null);
            id = batch.rpc.registerWorker(info).getWorkerId();
            ScheduledFuture<?> lease = null;
            try
            {
                lease = batch.timer.scheduleWithFixedDelay(this::renew, batch.heartbeatMs,
                        batch.heartbeatMs, TimeUnit.MILLISECONDS);
                pull(handler);
            }
            catch (Exception | Error error)
            {
                batch.fail(error);
                throw error;
            }
            finally
            {
                if (lease != null) lease.cancel(false);
                synchronized (this) { stopped = true; }
                batch.rpc.terminateWorker(id);
            }
        }
        catch (Exception | Error error)
        {
            batch.fail(error);
            throw new CompletionException(error);
        }
    }

    private synchronized void renew()
    {
        if (stopped) return;
        try { batch.rpc.extendLease(id); }
        catch (Exception e) { batch.fail(e); }
    }

    private void pull(Function<Input, Output> handler) throws Exception
    {
        while (true)
        {
            batch.check();
            TaskBatch tasks = batch.rpc.getTasksToExecute(id);
            if (tasks.isEndOfTasks()) return;
            if (tasks.getTasks().size() != 1) throw new IllegalStateException("Expected a single batch task");
            TaskInfo task = tasks.getTasks().get(0);
            try
            {
                batch.check();
                queue.process(task, handler);
                batch.check();
                task.setSuccess(true);
            }
            catch (RuntimeException | Error failure)
            {
                batch.fail(failure);
                task.setSuccess(false);
                try { batch.rpc.completeTasks(id, tasks.getTasks()); }
                catch (Exception report) { failure.addSuppressed(report); }
                throw failure;
            }
            batch.rpc.completeTasks(id, tasks.getTasks());
        }
    }
}

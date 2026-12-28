/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.grpc.Context;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Bounds all blocking gRPC calls made on this thread, including planner callbacks. */
public final class NativeRpcDeadline implements AutoCloseable
{
    private static final ScheduledExecutorService TIMER = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "native-planning-deadline");
        thread.setDaemon(true);
        return thread;
    });

    private final Context.CancellableContext context;
    private final Context previous;

    public NativeRpcDeadline(long timeoutMillis)
    {
        if (timeoutMillis <= 0) throw new IllegalArgumentException("RPC timeout must be positive");
        context = Context.current().withDeadlineAfter(timeoutMillis, TimeUnit.MILLISECONDS, TIMER);
        previous = context.attach();
    }

    @Override
    public void close()
    {
        context.detach(previous);
        context.cancel(null);
    }
}

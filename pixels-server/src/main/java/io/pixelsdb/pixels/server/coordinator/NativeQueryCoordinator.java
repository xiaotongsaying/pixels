/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.server.coordinator;

import io.pixelsdb.pixels.common.metadata.MetadataService;
import io.pixelsdb.pixels.common.transaction.TransService;
import io.pixelsdb.pixels.common.turbo.FunctionService;
import io.pixelsdb.pixels.nativequery.api.NativeQueryEntry;
import io.pixelsdb.pixels.nativequery.converter.NativeQueryPlan;
import io.pixelsdb.pixels.nativequery.execution.NativeQueryControl;
import io.pixelsdb.pixels.nativequery.execution.NativeQueryExecutor;
import io.pixelsdb.pixels.nativequery.execution.NativeQueryResult;
import io.pixelsdb.pixels.planner.plan.physical.QueuedBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Value;

import javax.annotation.PreDestroy;
import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** QueryManager owns REST queues. This bean owns admitted Native work until transaction cleanup. */
@Component
public final class NativeQueryCoordinator
{
    private static final Logger log = LoggerFactory.getLogger(NativeQueryCoordinator.class);
    private final WorkerCoordinateHost host;
    private final Map<String, NativeQueryControl> active = new HashMap<>();
    private boolean closing;
    @Value("${pixels.query.batch-pull:true}")
    private boolean pull = true;
    @Value("${pixels.query.batch-workers:2}")
    private int workers = 2;
    @Value("${pixels.query.batch-timeout-ms:30000}")
    private long timeoutMs = 30000;

    public NativeQueryCoordinator(WorkerCoordinateHost host) { this.host = host; }

    public NativeQueryResult execute(String token, String schema, String sql,
                                     FunctionService platform, int limitRows) throws Exception
    {
        NativeQueryControl control = admit(token);
        try
        {
            MetadataService metadata = MetadataService.Instance();
            NativeQueryPlan logical = new NativeQueryEntry(metadata).planPixels(schema, sql);
            // The same executor serves CLI and REST. Never open a second transaction here.
            return new NativeQueryExecutor(metadata).execute(logical, TransService.Instance(),
                    platform, limitRows, control);
        }
        finally
        {
            release(token, control);
            log.debug("Released Native query {}, transaction {}", token, control.transactionId());
        }
    }

    synchronized NativeQueryControl admit(String token)
    {
        if (closing) throw new IllegalStateException("Native coordinator is stopping");
        InetSocketAddress endpoint = host.localEndpoint();
        NativeQueryControl control = new NativeQueryControl(pull && endpoint != null
                ? new QueuedBatch.Settings(endpoint, workers, timeoutMs) : null);
        if (active.putIfAbsent(token, control) != null)
            throw new IllegalStateException("Duplicate active query token");
        return control;
    }

    synchronized void release(String token, NativeQueryControl control)
    {
        active.remove(token, control);
        notifyAll();
    }

    public synchronized boolean cancel(String token)
    {
        NativeQueryControl query = active.get(token);
        return query != null && query.cancel();
    }

    /** Spring destroys this bean before its worker host. Never delete files under a running worker. */
    @PreDestroy
    public synchronized void shutdown()
    {
        if (closing) return;
        closing = true;
        active.values().forEach(NativeQueryControl::cancel);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!active.isEmpty())
        {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0)
            {
                log.warn("Timed out draining {} native queries", active.size());
                return;
            }
            try { TimeUnit.NANOSECONDS.timedWait(this, remaining); }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}

/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.execution;

import io.pixelsdb.pixels.planner.plan.physical.QueuedBatch;
import java.util.concurrent.CancellationException;

/** One query. Cancellation and entering commit are mutually exclusive. */
public final class NativeQueryControl
{
    public enum Phase { PLANNING, EXECUTING, COMMITTING, CANCELLING, FINISHED }

    private Phase phase = Phase.PLANNING;
    private Long transId;
    private final QueuedBatch.Settings queue;

    public NativeQueryControl() { this(null); }

    public NativeQueryControl(QueuedBatch.Settings queue) { this.queue = queue; }

    QueuedBatch.Settings queue() { return queue; }

    public synchronized Phase phase() { return phase; }
    public synchronized Long transactionId() { return transId; }

    public synchronized boolean cancel()
    {
        if (phase != Phase.PLANNING && phase != Phase.EXECUTING) return false;
        phase = Phase.CANCELLING;
        return true;
    }

    synchronized void checkActive()
    {
        if (phase == Phase.CANCELLING) throw new CancellationException("Native query cancelled");
        if (phase == Phase.FINISHED) throw new IllegalStateException("Native query already finished");
    }

    synchronized void opened(long id)
    {
        transId = id;
        checkActive();
    }

    synchronized void executing()
    {
        checkActive();
        phase = Phase.EXECUTING;
    }

    synchronized void committing()
    {
        checkActive();
        phase = Phase.COMMITTING;
    }

    synchronized void finish() { phase = Phase.FINISHED; }
}

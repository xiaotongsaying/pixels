/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.invoker.local;

import io.pixelsdb.pixels.common.turbo.FunctionService;
import io.pixelsdb.pixels.common.turbo.Invoker;
import io.pixelsdb.pixels.common.turbo.InvokerProvider;
import io.pixelsdb.pixels.common.turbo.WorkerType;
import io.pixelsdb.pixels.planner.plan.physical.input.ScanInput;
import io.pixelsdb.pixels.planner.plan.physical.output.ScanOutput;

public final class ScanInvokerProvider implements InvokerProvider
{
    @Override
    public WorkerType workerType() { return WorkerType.SCAN; }

    @Override
    public boolean compatibleWith(FunctionService service) { return service == FunctionService.local; }

    @Override
    public Invoker createInvoker()
    {
        return new LocalInvoker<>(workerType(), ScanInput.class, ScanOutput.class, LocalWorker::handleRequest);
    }
}

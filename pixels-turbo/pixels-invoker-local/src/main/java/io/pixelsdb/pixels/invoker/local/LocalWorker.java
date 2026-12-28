/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.invoker.local;

import io.pixelsdb.pixels.planner.plan.physical.input.AggregationInput;
import io.pixelsdb.pixels.planner.plan.physical.input.ScanInput;
import io.pixelsdb.pixels.planner.plan.physical.output.AggregationOutput;
import io.pixelsdb.pixels.planner.plan.physical.output.ScanOutput;
import io.pixelsdb.pixels.worker.common.*;
import org.apache.logging.log4j.LogManager;
import java.util.UUID;

/** Local platform entry points. Metrics and request IDs belong to exactly one invocation. */
final class LocalWorker
{
    private LocalWorker() { }

    private static WorkerContext context()
    {
        return new WorkerContext(LogManager.getLogger(LocalWorker.class),
                new WorkerMetrics(), UUID.randomUUID().toString());
    }

    static ScanOutput handleRequest(ScanInput input)
    {
        return new BaseScanWorker(context()).process(input);
    }

    static AggregationOutput handleRequest(AggregationInput input)
    {
        return new BaseAggregationWorker(context()).process(input);
    }
}

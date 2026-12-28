/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.planner.plan.physical;

import io.pixelsdb.pixels.common.turbo.Invoker;
import java.util.concurrent.CompletableFuture;

/** Launch a worker that repeatedly claims tasks, instead of invoking once per input. */
public interface BatchWorkerInvoker extends Invoker
{
    CompletableFuture<Void> launch(BatchWorker worker);
}

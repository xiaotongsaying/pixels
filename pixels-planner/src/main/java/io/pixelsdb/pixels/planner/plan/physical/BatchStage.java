/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.planner.plan.physical;

import io.pixelsdb.pixels.common.turbo.*;
import io.pixelsdb.pixels.planner.plan.physical.input.ScanInput;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;

/** Dispatch shared by batch scans and aggregations. The normal Turbo policy permits stage overlap. */
final class BatchStage
{
    static final BatchStage DEFAULT = new BatchStage(InvokerFactory::Instance, false);
    private final Supplier<InvokerFactory> invokers;
    private final boolean barrier;

    private BatchStage(Supplier<InvokerFactory> invokers, boolean barrier)
    {
        this.invokers = invokers;
        this.barrier = barrier;
    }

    static BatchStage blocking(InvokerFactory factory)
    {
        java.util.Objects.requireNonNull(factory, "invoker factory");
        return new BatchStage(() -> factory, true);
    }

    @SuppressWarnings("unchecked")
    CompletableFuture<? extends Output>[] run(WorkerType type, List<? extends Input> inputs)
    {
        InvokerFactory factory = invokers.get();
        // Local paths must be closed before a downstream file reader can open them.
        boolean waitForAll = barrier || factory.getFunctionService() == FunctionService.local;
        Invoker invoker = factory.getInvoker(type);
        if (invoker == null) throw new IllegalStateException("No InvokerProvider for " + type);
        CompletableFuture<Output>[] tasks = new CompletableFuture[inputs.size()];
        int i = 0;
        try
        {
            for (Input input : inputs)
            {
                CompletableFuture<Output> task = java.util.Objects.requireNonNull(invoker.invoke(input));
                tasks[i] = waitForAll ? task.thenApply(out -> checked(type, input, out)) : task;
                i++;
            }
        }
        catch (RuntimeException | Error failure)
        {
            // A synchronous submit failure must not leave earlier workers racing query cleanup.
            if (waitForAll) CompletableFuture.allOf(java.util.Arrays.copyOf(tasks, i))
                    .handle((unused, error) -> null).join();
            throw failure;
        }

        if (waitForAll) CompletableFuture.allOf(tasks).join();
        else
        {
            try { OperatorExecutor.waitForCompletion(tasks); }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
                throw new CompletionException(e);
            }
        }
        return tasks;
    }

    private static Output checked(WorkerType type, Input input, Output output)
    {
        if (output == null || !output.isSuccessful())
        {
            String stage = type == WorkerType.SCAN ? "Scan" : "Final aggregation";
            throw new IllegalStateException(stage + " worker failed: " +
                    (output == null ? "null output" : output.getErrorMessage()));
        }
        // The planner wires each partial file to every final partition before launch.
        if (input instanceof ScanInput && ((ScanInput) input).isPartialAggregationPresent()
                && !Collections.singletonList(((ScanInput) input).getOutput().getPath()).equals(output.getOutputs()))
        {
            throw new IllegalStateException("Scan worker returned an unexpected partial file");
        }
        return output;
    }
}

/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.invoker.local;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.serializer.SerializerFeature;
import io.pixelsdb.pixels.common.turbo.Input;
import io.pixelsdb.pixels.planner.plan.physical.BatchWorker;
import io.pixelsdb.pixels.planner.plan.physical.BatchWorkerInvoker;
import io.pixelsdb.pixels.common.turbo.Output;
import io.pixelsdb.pixels.common.turbo.WorkerType;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;

/** In-process transport. The worker receives an isolated request, just like a remote handler. */
final class LocalInvoker<I extends Input> implements BatchWorkerInvoker
{
    // Each worker also runs its own split threads. Bound concurrent workers independently.
    private static final ExecutorService workers = Executors.newFixedThreadPool(
            Math.max(2, Math.min(8, Runtime.getRuntime().availableProcessors())), task -> {
                Thread thread = new Thread(task, "pixels-local-invoker");
                thread.setDaemon(true);
                return thread;
            });

    private final WorkerType type;
    private final Class<I> inputType;
    private final Class<? extends Output> outputType;
    private final Function<I, Output> handler;

    LocalInvoker(WorkerType type, Class<I> inputType, Class<? extends Output> outputType,
                 Function<I, Output> handler)
    {
        this.type = type;
        this.inputType = inputType;
        this.outputType = outputType;
        this.handler = handler;
    }

    @Override
    public CompletableFuture<Output> invoke(Input input)
    {
        String request = JSON.toJSONString(inputType.cast(input), SerializerFeature.DisableCircularReferenceDetect);
        return CompletableFuture.supplyAsync(() -> handler.apply(JSON.parseObject(request, inputType)), workers);
    }

    @Override
    public CompletableFuture<Void> launch(BatchWorker worker)
    {
        // Run the handler on this worker thread. Nested submissions could exhaust the same pool.
        return CompletableFuture.runAsync(() -> worker.run(input -> {
            String request = JSON.toJSONString(inputType.cast(input), SerializerFeature.DisableCircularReferenceDetect);
            return handler.apply(JSON.parseObject(request, inputType));
        }), workers);
    }

    @Override
    public Output parseOutput(String json) { return JSON.parseObject(json, outputType); }

    @Override
    public String getFunctionName() { return "local-" + type.name(); }

    @Override
    public int getMemoryMB() { return 0; } // Local workers share the JVM, no per-request allocation.
}

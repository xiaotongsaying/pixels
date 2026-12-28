/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.planner.plan.physical;

import io.pixelsdb.pixels.common.task.Task;
import io.pixelsdb.pixels.common.turbo.*;
import io.pixelsdb.pixels.planner.coordinate.*;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.function.Function;

/** Queue only opaque references over gRPC. Local inputs and outputs never leave their owning JVM. */
final class BatchQueue
{
    final StageCoordinator stage;
    final List<? extends Input> inputs;
    final WorkerType type;
    final String key;
    private final AtomicIntegerArray claimed;
    private final CompletableFuture<Output>[] outputs;

    @SuppressWarnings("unchecked")
    BatchQueue(PlanCoordinator plan, WorkerType type, List<? extends Input> inputs, int downstream)
    {
        this.inputs = inputs;
        this.type = type;
        this.key = type.name() + "-" + UUID.randomUUID();
        claimed = new AtomicIntegerArray(inputs.size());
        outputs = new CompletableFuture[inputs.size()];
        int id = plan.assignStageId();
        List<Task> tasks = new ArrayList<>(inputs.size());
        for (int i = 0; i < inputs.size(); i++)
        {
            Input input = inputs.get(i);
            if (input.getTransId() != plan.getTransId())
                throw new IllegalArgumentException("Input transaction differs from plan");
            input.setStageId(id);
            tasks.add(new Task(i, key));
        }
        stage = StageCoordinator.queuedBatch(id, tasks);
        plan.addStageCoordinator(stage, new StageDependency(id, downstream, downstream >= 0));
    }

    void process(TaskInfo task, Function<Input, Output> handler)
    {
        int i = task.getTaskId();
        if (!key.equals(task.getPayload()) || i < 0 || i >= inputs.size() || !claimed.compareAndSet(i, 0, 1))
            throw new IllegalStateException("Invalid or duplicate batch task " + i);
        Input input = inputs.get(i);
        Output output = BatchStage.checked(type, input, handler.apply(input));
        outputs[i] = CompletableFuture.completedFuture(output);
    }

    CompletableFuture<Output>[] results()
    {
        for (CompletableFuture<Output> output : outputs)
            Objects.requireNonNull(output, "Task completed without an output");
        return outputs;
    }
}

/*
 * Copyright 2023 PixelsDB.
 *
 * This file is part of Pixels.
 *
 * Pixels is free software: you can redistribute it and/or modify
 * it under the terms of the Affero GNU General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Pixels is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * Affero GNU General Public License for more details.
 *
 * You should have received a copy of the Affero GNU General Public
 * License along with Pixels.  If not, see
 * <https://www.gnu.org/licenses/>.
 */
package io.pixelsdb.pixels.planner.plan.physical;

import io.pixelsdb.pixels.common.turbo.InvokerFactory;
import io.pixelsdb.pixels.common.turbo.Output;
import io.pixelsdb.pixels.common.turbo.WorkerType;
import io.pixelsdb.pixels.planner.plan.physical.input.AggregationInput;
import io.pixelsdb.pixels.planner.plan.physical.input.ScanInput;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static com.google.common.base.Preconditions.checkArgument;
import static io.pixelsdb.pixels.planner.plan.physical.OperatorExecutor.waitForCompletion;

/**
 * @author hank
 * @create 2023-09-19
 */
public class AggregationBatchOperator extends AggregationOperator
{
    private BatchStage stage = BatchStage.DEFAULT;

    public AggregationBatchOperator(String name, List<AggregationInput> finalAggrInputs, List<ScanInput> scanInputs)
    {
        super(name, finalAggrInputs, scanInputs);
    }

    void useQueuedStage(QueuedBatch batch) { this.stage = batch; }

    /** Bind this plan before execute(). Complete every worker before exposing its output files. */
    public void useBlockingInvokers(InvokerFactory factory)
    {
        stage = BatchStage.blocking(factory);
    }

    @Override
    public CompletableFuture<CompletableFuture<? extends Output>[]> execute()
    {
        return executePrev().thenApply(unused -> {
            this.finalAggrOutputs = stage.run(WorkerType.AGGREGATION, finalAggrInputs);
            return this.finalAggrOutputs;
        });
    }

    @Override
    public CompletableFuture<Void> executePrev()
    {
        // Propagate submission errors and failed futures to execute(), including on the operator thread.
        return CompletableFuture.runAsync(() -> {
            if (this.child != null)
            {
                checkArgument(this.scanInputs.isEmpty(), "scanInputs is not empty");
                this.scanOutputs = new CompletableFuture[0];
                try
                {
                    waitForCompletion(this.child.execute().join());
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                    throw new CompletionException(e);
                }
            }
            else if (!this.scanInputs.isEmpty())
            {
                this.scanOutputs = stage.run(WorkerType.SCAN, scanInputs);
            }
            else
            {
                // No registered files. The caller must have provided a typed empty partial.
                for (AggregationInput input : finalAggrInputs)
                    checkArgument(!input.getAggregatedTableInfo().getInputFiles().isEmpty(), "scanInputs is empty");
                this.scanOutputs = new CompletableFuture[0];
            }
        }, operatorService);
    }
}

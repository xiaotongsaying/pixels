/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.execution;

import io.pixelsdb.pixels.common.physical.Storage;
import io.pixelsdb.pixels.common.turbo.FunctionService;
import io.pixelsdb.pixels.common.turbo.InvokerFactory;
import io.pixelsdb.pixels.common.turbo.Output;
import io.pixelsdb.pixels.nativequery.physical.NativePhysicalPlan;
import io.pixelsdb.pixels.planner.plan.physical.*;
import io.pixelsdb.pixels.planner.plan.physical.input.AggregationInput;
import io.pixelsdb.pixels.planner.plan.physical.input.ScanInput;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;

/** Bind file locations on a fresh plan. Only the root operator schedules workers. */
final class NativeBatchExecution
{
    NativeQueryResult execute(NativePhysicalPlan plan, FunctionService service, int limitRows,
                              NativeQueryControl control) throws IOException
    {
        try (NativeOutputFiles files = new NativeOutputFiles(service, plan.getTransId()))
        {
            prepare(plan, files, service);
            // Register only after output paths are final. Release before deleting the workspace.
            try (QueuedBatch ignored = service == FunctionService.local && control.queue() != null
                    ? new QueuedBatch(plan.getTransId(), plan.getRootOperator(), InvokerFactory.forService(service),
                            control.queue(), control::checkActive) : null)
            {
                control.checkActive();
                CompletableFuture<? extends Output>[] outputs = plan.getRootOperator().execute().join();
                control.checkActive();
                return collect(plan, files, outputs, limitRows);
            }
        }
        catch (CompletionException | CancellationException failure)
        {
            Throwable cause = failure;
            while (cause instanceof CompletionException && cause.getCause() != null) cause = cause.getCause();
            throw new IOException("Batch execution failed: " + cause.getMessage(), failure);
        }
    }

    private void prepare(NativePhysicalPlan plan, NativeOutputFiles files, FunctionService service) throws IOException
    {
        Operator root = plan.getRootOperator();
        boolean aggregate = root instanceof AggregationBatchOperator;
        Storage.Scheme scheme = files.storage.getScheme();
        Map<String, String> partials = new HashMap<>();
        int task = 0;
        for (ScanInput input : plan.getScanInputs())
        {
            if (input.getTableInfo().getStorageInfo().getScheme() != scheme ||
                    input.getOutput().getStorageInfo().getScheme() != scheme ||
                    input.isPartialAggregationPresent() != aggregate)
                throw new IllegalArgumentException("Expected " + scheme + " batch input and intermediate storage");
            if (aggregate)
            {
                String path = files.allocate("partial-" + task + ".pxl");
                partials.put(input.getOutput().getPath(), path);
                input.getOutput().setPath(path);
            }
            else input.getOutput().setPath(files.scanFolder(task, input.getTableInfo().getInputSplits().size()));
            task++;
        }
        if (!aggregate)
        {
            ((ScanBatchOperator) root).useBlockingInvokers(InvokerFactory.forService(service));
            return;
        }

        AggregationBatchOperator operator = (AggregationBatchOperator) root;
        String empty = null;
        int partition = 0;
        for (AggregationInput input : operator.getFinalAggrInputs())
        {
            if (input.getAggregatedTableInfo().getStorageInfo().getScheme() != scheme ||
                    input.getOutput().getStorageInfo().getScheme() != scheme)
                throw new IllegalArgumentException("Expected " + scheme + " batch aggregation storage");
            List<String> paths = new ArrayList<>();
            for (String original : input.getAggregatedTableInfo().getInputFiles())
                paths.add(Objects.requireNonNull(partials.get(original), "Unknown partial file in physical plan"));
            if (partials.isEmpty())
            {
                if (empty == null) empty = new EmptyAggregateInput().write(plan.getLogicalPlan(), files);
                paths.add(empty);
            }
            input.getAggregatedTableInfo().setInputFiles(paths);
            input.getOutput().setPath(files.allocate("final-" + partition++ + ".pxl"));
        }
        operator.useBlockingInvokers(InvokerFactory.forService(service));
    }

    private NativeQueryResult collect(NativePhysicalPlan plan, NativeOutputFiles files,
                                      CompletableFuture<? extends Output>[] outputs, int limitRows) throws IOException
    {
        List<List<String>> rows = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        Operator root = plan.getRootOperator();
        NativeResultReader reader = new NativeResultReader();
        for (int i = 0; i < outputs.length; i++)
        {
            List<String> paths = outputs[i].join().getOutputs();
            if (root instanceof AggregationBatchOperator)
            {
                AggregationInput input = ((AggregationBatchOperator) root).getFinalAggrInputs().get(i);
                if (!Collections.singletonList(input.getOutput().getPath()).equals(paths))
                    throw new IOException("Missing or unexpected final aggregation output");
            }
            else if (paths == null || !new HashSet<>(ScanInput.generateOutputPaths(plan.getScanInputs().get(i)))
                    .containsAll(paths))
                throw new IOException("Unexpected scan output");
            for (String path : paths)
            {
                files.validate(path);
                if (!seen.add(path)) throw new IOException("Duplicate result file: " + path);
                if (rows.size() < limitRows)
                    reader.read(files.storage, path, plan.getLogicalPlan(), rows, plan.getTransId(), limitRows);
            }
        }
        return new NativeQueryResult(plan.getLogicalPlan(), rows);
    }
}

/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.execution;

import io.pixelsdb.pixels.common.turbo.*;
import io.pixelsdb.pixels.planner.plan.physical.AggregationBatchOperator;
import io.pixelsdb.pixels.planner.plan.physical.domain.OutputInfo;
import io.pixelsdb.pixels.planner.plan.physical.input.AggregationInput;
import io.pixelsdb.pixels.planner.plan.physical.input.ScanInput;
import io.pixelsdb.pixels.planner.plan.physical.output.ScanOutput;
import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class NativeBatchDispatchTest
{
    private final Invoker scan = mock(Invoker.class);
    private final Invoker aggregate = mock(Invoker.class);

    private AggregationBatchOperator plan(int count)
    {
        InvokerFactory factory = mock(InvokerFactory.class);
        when(factory.getInvoker(WorkerType.SCAN)).thenReturn(scan);
        when(factory.getInvoker(WorkerType.AGGREGATION)).thenReturn(aggregate);
        List<ScanInput> inputs = new ArrayList<>();
        for (int i = 0; i < count; i++)
        {
            ScanInput input = new ScanInput();
            input.setPartialAggregationPresent(true);
            input.setOutput(new OutputInfo("partial-" + i, null, true));
            inputs.add(input);
        }
        AggregationBatchOperator root = new AggregationBatchOperator("test",
                Collections.singletonList(new AggregationInput()), inputs);
        root.useBlockingInvokers(factory);
        return root;
    }

    private Output partial(int i)
    {
        ScanOutput out = new ScanOutput();
        out.setSuccessful(true);
        out.addOutput("partial-" + i);
        return out;
    }

    @Test void discoversProvidersWithoutInitializingAws()
    {
        InvokerFactory local = InvokerFactory.forService(FunctionService.local);
        for (WorkerType type : Arrays.asList(WorkerType.SCAN, WorkerType.AGGREGATION))
        {
            assertEquals("local-" + type.name(), local.getInvoker(type).getFunctionName());
            boolean found = false;
            for (InvokerProvider provider : ServiceLoader.load(InvokerProvider.class))
                if (provider.compatibleWith(FunctionService.lambda) && provider.workerType() == type)
                    found = true;
            assertTrue(found, "Missing Lambda provider for " + type);
        }
    }

    @Test void launchesAllScansButWaitsForLastPartialBeforeFinal() throws Exception
    {
        CountDownLatch submitted = new CountDownLatch(3);
        CompletableFuture<Output> delayed = new CompletableFuture<>();
        when(scan.invoke(any())).thenAnswer(call -> {
            ScanInput input = call.getArgument(0);
            int i = Integer.parseInt(input.getOutput().getPath().substring(8));
            submitted.countDown();
            return i == 0 ? delayed : CompletableFuture.completedFuture(partial(i));
        });
        when(aggregate.invoke(any())).thenReturn(CompletableFuture.completedFuture(partial(3)));
        CompletableFuture<?> query = plan(3).execute();
        try
        {
            assertTrue(submitted.await(5, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> query.get(150, TimeUnit.MILLISECONDS));
            verifyNoInteractions(aggregate);
        }
        finally { delayed.complete(partial(0)); }
        query.get(5, TimeUnit.SECONDS);
        verify(aggregate).invoke(any(AggregationInput.class));
    }

    @Test void rejectsFailedOutputAndIncorrectPartial() throws Exception
    {
        for (Output bad : Arrays.asList(new ScanOutput(), partial(99)))
        {
            when(scan.invoke(any())).thenReturn(CompletableFuture.completedFuture(bad));
            CompletableFuture<?> query = plan(1).execute();
            assertThrows(ExecutionException.class, () -> query.get(5, TimeUnit.SECONDS));
        }
        verifyNoInteractions(aggregate);
    }

    @Test void failedFutureIsPropagatedWithoutHanging()
    {
        CompletableFuture<Output> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("transport error"));
        when(scan.invoke(any())).thenReturn(failed);
        CompletableFuture<?> query = plan(1).execute();
        ExecutionException error = assertThrows(ExecutionException.class, () -> query.get(5, TimeUnit.SECONDS));
        assertEquals("transport error", error.getCause().getMessage());
        verifyNoInteractions(aggregate);
    }

    @Test void drainsPreviouslySubmittedTasksWhenSubmissionThrows() throws Exception
    {
        CompletableFuture<Output> pending = new CompletableFuture<>();
        CountDownLatch rejected = new CountDownLatch(1);
        when(scan.invoke(any())).thenReturn(pending).thenAnswer(call -> {
            rejected.countDown();
            throw new RejectedExecutionException("submission failed");
        });
        CompletableFuture<?> query = plan(2).execute();
        try
        {
            assertTrue(rejected.await(5, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> query.get(150, TimeUnit.MILLISECONDS));
        }
        finally { pending.complete(partial(0)); }
        ExecutionException error = assertThrows(ExecutionException.class, () -> query.get(5, TimeUnit.SECONDS));
        assertEquals("submission failed", error.getCause().getMessage());
        verifyNoInteractions(aggregate);
    }
}

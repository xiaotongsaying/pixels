/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.execution;

import io.pixelsdb.pixels.nativequery.converter.NativeQueryPlan;
import io.pixelsdb.pixels.nativequery.physical.*;
import io.pixelsdb.pixels.common.exception.*;
import io.pixelsdb.pixels.common.metadata.*;
import io.pixelsdb.pixels.common.transaction.*;
import io.pixelsdb.pixels.common.turbo.FunctionService;
import java.io.IOException;

public final class NativeQueryExecutor
{
    private final MetadataService metadata;
    private final long rpcTimeout = budget("native.physical.plan.timeout.ms", 30000);
    private final long rollbackTimeout = budget("native.physical.rollback.timeout.ms", 5000);
    public NativeQueryExecutor(MetadataService metadata) { this.metadata = java.util.Objects.requireNonNull(metadata); }

    private static long budget(String name, long fallback)
    {
        String configured = io.pixelsdb.pixels.common.utils.ConfigFactory.Instance().getProperty(name);
        long value = configured == null ? fallback : Long.parseLong(configured);
        if (value <= 0) throw new IllegalArgumentException(name + " must be positive");
        return value;
    }

    public NativeQueryResult execute(NativeQueryPlan logical, TransService transactions)
            throws IOException, MetadataException, TransException
    {
        return execute(logical, transactions, FunctionService.local);
    }

    public NativeQueryResult execute(NativeQueryPlan logical, TransService transactions, FunctionService service)
            throws IOException, MetadataException, TransException
    {
        return execute(logical, transactions, service, Integer.MAX_VALUE);
    }

    public NativeQueryResult execute(NativeQueryPlan logical, TransService transactions,
                                     FunctionService service, int limitRows)
            throws IOException, MetadataException, TransException
    {
        return execute(logical, transactions, service, limitRows, new NativeQueryControl());
    }

    public NativeQueryResult execute(NativeQueryPlan logical, TransService transactions,
                                     FunctionService service, int limitRows, NativeQueryControl control)
            throws IOException, MetadataException, TransException
    {
        if (limitRows < 0) throw new IllegalArgumentException("limitRows must be non-negative");
        TransContext transaction = null;
        try (NativeRpcDeadline ignored = new NativeRpcDeadline(rpcTimeout))
        {
            control.checkActive();
            transaction = transactions.beginTrans(true);
            control.opened(transaction.getTransId());
            NativePhysicalPlan plan = new NativePhysicalPlanner(metadata).plan(logical, transaction);
            control.executing();
            NativeQueryResult result = new NativeBatchExecution().execute(plan, service, limitRows, control);
            // Workers have settled and output files have been read and cleaned.
            control.committing();
            if (!transactions.commitTrans(transaction.getTransId(), true))
                throw new TransException("Failed to commit native query transaction");
            return result;
        }
        catch (IOException | MetadataException | TransException | RuntimeException | Error failure)
        {
            if (transaction != null)
            {
                try (NativeRpcDeadline ignored = new NativeRpcDeadline(rollbackTimeout))
                {
                    if (!transactions.rollbackTrans(transaction.getTransId(), true))
                        throw new TransException("Failed to roll back native query transaction");
                }
                catch (TransException | RuntimeException | Error cleanup)
                {
                    if (cleanup != failure) failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        }
        finally
        {
            control.finish();
            if (transaction != null) MetadataCache.Instance().dropCache(transaction.getTransId());
        }
    }
}

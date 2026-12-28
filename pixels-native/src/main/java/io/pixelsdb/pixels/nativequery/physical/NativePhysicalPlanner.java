/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.pixelsdb.pixels.nativequery.converter.NativeQueryPlan;

import io.pixelsdb.pixels.common.exception.MetadataException;
import io.pixelsdb.pixels.common.exception.TransException;
import io.pixelsdb.pixels.common.metadata.MetadataService;
import io.pixelsdb.pixels.common.metadata.MetadataCache;
import io.pixelsdb.pixels.common.transaction.TransContext;
import io.pixelsdb.pixels.common.transaction.TransService;
import io.pixelsdb.pixels.common.utils.ConfigFactory;
import io.pixelsdb.pixels.daemon.TransProto;
import io.pixelsdb.pixels.planner.PixelsPlanner;
import io.pixelsdb.pixels.planner.plan.physical.Operator;
import io.pixelsdb.pixels.planner.plan.physical.ScanBatchOperator;

import java.io.IOException;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Builds physical scan operators without executing them or initializing an Invoker.
 * RPC budgets: native.physical.plan.timeout.ms (default 30000) and
 * native.physical.rollback.timeout.ms (default 5000).
 */
public final class NativePhysicalPlanner
{
    private final MetadataService metadata;
    private final long planningTimeoutMillis;
    private final long rollbackTimeoutMillis;

    public NativePhysicalPlanner(MetadataService metadata)
    {
        this(metadata, timeout("native.physical.plan.timeout.ms", 30000),
                timeout("native.physical.rollback.timeout.ms", 5000));
    }

    NativePhysicalPlanner(MetadataService metadata, long planningTimeoutMillis, long rollbackTimeoutMillis)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
        if (planningTimeoutMillis <= 0 || rollbackTimeoutMillis <= 0)
            throw new IllegalArgumentException("Native planning timeouts must be positive");
        this.planningTimeoutMillis = planningTimeoutMillis;
        this.rollbackTimeoutMillis = rollbackTimeoutMillis;
    }

    private static long timeout(String key, long defaultValue)
    {
        String value = ConfigFactory.Instance().getProperty(key);
        return value == null ? defaultValue : Long.parseLong(value);
    }

    /**
     * EXPLAIN owns a short transaction; the returned text cannot be executed.
     * Rollback is bounded and best-effort: an RPC timeout cannot establish the server's final outcome.
     */
    public String explain(NativeQueryPlan logical, TransService transactions)
            throws IOException, MetadataException, TransException
    {
        requireNonNull(logical, "logical plan is null");
        requireNonNull(transactions, "transactions is null");
        TransContext transaction = null;
        try (NativeRpcDeadline ignored = new NativeRpcDeadline(planningTimeoutMillis))
        {
            transaction = transactions.beginTrans(true);
            String text = plan(logical, transaction).explain();
            if (!transactions.commitTrans(transaction.getTransId(), true))
            {
                throw new TransException("Failed to commit physical EXPLAIN transaction");
            }
            return text;
        }
        catch (IOException | MetadataException | TransException | RuntimeException | Error failure)
        {
            // The planning scope is already detached: rollback gets a fresh RPC budget.
            try (NativeRpcDeadline ignored = new NativeRpcDeadline(rollbackTimeoutMillis))
            {
                if (transaction != null && !transactions.rollbackTrans(transaction.getTransId(), true))
                {
                    throw new TransException("Failed to roll back physical EXPLAIN transaction");
                }
            }
            catch (TransException | RuntimeException | Error cleanupFailure)
            {
                if (cleanupFailure != failure) failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
        finally
        {
            // EXPLAIN owns this cache; never discard a caller-owned transaction's cache in plan().
            if (transaction != null) MetadataCache.Instance().dropCache(transaction.getTransId());
        }
    }

    /** The caller owns this live, read-only transaction and its eventual completion. */
    public NativePhysicalPlan plan(NativeQueryPlan logical, TransContext transaction)
            throws IOException, MetadataException
    {
        try (NativeRpcDeadline ignored = new NativeRpcDeadline(planningTimeoutMillis))
        {
            return planWithinDeadline(logical, transaction);
        }
    }

    private NativePhysicalPlan planWithinDeadline(NativeQueryPlan logical, TransContext transaction)
            throws IOException, MetadataException
    {
        requireNonNull(logical, "logical plan is null");
        requireNonNull(transaction, "transaction is null");
        if (!transaction.isReadOnly() || transaction.getStatus() != TransProto.TransStatus.PENDING)
        {
            throw new IllegalArgumentException("Physical planning requires a pending read-only transaction");
        }
        ConfigFactory config = ConfigFactory.Instance();
        if (!"batch".equalsIgnoreCase(config.getProperty("executor.exchange.method")))
        {
            throw new UnsupportedOperationException("Native physical EXPLAIN currently supports batch exchange only");
        }
        boolean ordered = Boolean.parseBoolean(config.getProperty("executor.ordered.layout.enabled"));
        boolean compact = Boolean.parseBoolean(config.getProperty("executor.compact.layout.enabled"));
        if (!ordered && !compact)
        {
            throw new IllegalArgumentException("Enable an ordered or compact layout path for scanning");
        }
        NativePlanningMetadata.prepare(transaction.getTransId(), logical.getRootTable(), metadata);
        PixelsPlanner planner = new PixelsPlanner(transaction.getTransId(), transaction.getTimestamp(),
                logical.getPlannerRoot(), ordered, compact, Optional.of(metadata));
        final Operator operator;
        try
        {
            operator = planner.getRootOperator();
        }
        catch (IllegalArgumentException failure)
        {
            if ("scanInputs is empty".equals(failure.getMessage()))
            {
                throw new UnsupportedOperationException(
                        "No scan inputs: check readable layouts and registered files; empty scans are not supported yet", failure);
            }
            throw failure;
        }
        if (!(operator instanceof ScanBatchOperator)
                && !(operator instanceof io.pixelsdb.pixels.planner.plan.physical.AggregationBatchOperator))
        {
            throw new UnsupportedOperationException("Expected batch scan or aggregate, got " + operator.getClass().getSimpleName());
        }
        return new NativePhysicalPlan(logical, operator,
                transaction.getTransId(), transaction.getTimestamp());
    }
}

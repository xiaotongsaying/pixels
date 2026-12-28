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
package io.pixelsdb.pixels.server.controller;

import io.pixelsdb.pixels.common.error.ErrorCode;
import io.pixelsdb.pixels.common.exception.QueryScheduleException;
import io.pixelsdb.pixels.common.exception.QueryServerException;
import io.pixelsdb.pixels.common.server.ExecutionHint;
import io.pixelsdb.pixels.common.server.QueryEngine;
import io.pixelsdb.pixels.common.server.QueryStatus;
import io.pixelsdb.pixels.common.server.rest.request.SubmitQueryRequest;
import io.pixelsdb.pixels.common.server.rest.response.GetQueryResultResponse;
import io.pixelsdb.pixels.common.server.rest.response.SubmitQueryResponse;
import io.pixelsdb.pixels.common.turbo.QueryScheduleService;
import io.pixelsdb.pixels.common.utils.ConfigFactory;
import io.pixelsdb.pixels.server.query.QueryRouter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.stereotype.Service;

import javax.annotation.PreDestroy;
import java.util.Iterator;
import java.util.UUID;
import java.util.concurrent.*;

import static com.google.common.base.Preconditions.checkArgument;
import static io.pixelsdb.pixels.common.utils.Constants.RELAXED_EXECUTION_MAX_POSTPONE_SEC;
import static io.pixelsdb.pixels.common.utils.Constants.RELAXED_EXECUTION_RETRY_INTERVAL_SEC;
import static io.pixelsdb.pixels.server.constant.ControllerParameters.*;

/**
 * Owns the async query lifecycle for both engines. Only queued Trino queries
 * consult the MPP scheduler. Worker platform selection stays inside each engine.
 * @author hank
 * @create 2023-06-01
 */
@Service
public class QueryManager
{
    private static final Logger log = LogManager.getLogger(QueryManager.class);
    private final QueryRouter router;

    private static final class ReceivedQuery
    {
        private final QueryEngine engine;
        private final String traceToken;
        private final SubmitQueryRequest request;
        private final long receivedTimeMs;

        public ReceivedQuery(QueryEngine engine, String traceToken, SubmitQueryRequest request, long receivedTimeMs)
        {
            this.engine = engine;
            this.traceToken = traceToken;
            this.request = request;
            this.receivedTimeMs = receivedTimeMs;
        }
    }

    private final LinkedBlockingQueue<ReceivedQuery> pendingQueueRe = new LinkedBlockingQueue<>();
    private final ConcurrentLinkedQueue<ReceivedQuery> pendingQueueRe2nd = new ConcurrentLinkedQueue<>();
    private final LinkedBlockingQueue<ReceivedQuery> pendingQueueBe = new LinkedBlockingQueue<>();
    private final ConcurrentHashMap<String, ReceivedQuery> runningQueries = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, GetQueryResultResponse> queryResults = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Object> finishedQueries = new ConcurrentHashMap<>();
    private final ExecutorService relaxedSubmitService = Executors.newSingleThreadExecutor();
    private final ExecutorService relaxedRetryService = Executors.newSingleThreadExecutor();
    private final ExecutorService bestEffortSubmitService = Executors.newSingleThreadExecutor();
    private final ScheduledExecutorService maintenance = Executors.newSingleThreadScheduledExecutor();
    private final ExecutorService executeService = Executors.newCachedThreadPool();
    private QueryScheduleService queryScheduleService;
    private volatile boolean running;

    // Native-only servers do not require Trino session settings or a running MPP scheduler.
    private synchronized QueryScheduleService scheduler() throws QueryScheduleException
    {
        if (queryScheduleService == null)
        {
            ConfigFactory config = ConfigFactory.Instance();
            queryScheduleService = new QueryScheduleService(config.getProperty("query.schedule.server.host"),
                    Integer.parseInt(config.getProperty("query.schedule.server.port")), false);
        }
        return queryScheduleService;
    }

    public QueryManager(QueryRouter router)
    {
        this.router = router;
        this.running = true;
        this.relaxedSubmitService.submit(() -> {
            while (running)
            {
                ReceivedQuery query = null;
                try
                {
                    query = pendingQueueRe.poll(60, TimeUnit.SECONDS);
                    if (query != null)
                    {
                        checkArgument(query.request.getExecutionHint() == ExecutionHint.RELAXED,
                                "pending queue should only contain cost-effective queries");
                        if (query.engine == QueryEngine.NATIVE || scheduler().getQuerySlots().mppSlots > 0)
                        {
                            submit(query);
                        }
                        else
                        {
                            // no available slots, put the request to the secondary pending queue
                            pendingQueueRe2nd.add(query);
                        }
                    }
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                    return;
                }
                catch (QueryScheduleException | RuntimeException e)
                {
                    if (query != null) fail(query, e);
                }
            }
        });
        this.relaxedSubmitService.shutdown();

        this.relaxedRetryService.submit(() -> {
            while (running)
            {
                try
                {
                    TimeUnit.SECONDS.sleep(RELAXED_EXECUTION_RETRY_INTERVAL_SEC);
                    for (Iterator<ReceivedQuery> it = pendingQueueRe2nd.iterator(); it.hasNext(); )
                    {
                        ReceivedQuery query = it.next();
                        if ((System.currentTimeMillis() - query.receivedTimeMs) / 1000 >
                                RELAXED_EXECUTION_MAX_POSTPONE_SEC - RELAXED_EXECUTION_RETRY_INTERVAL_SEC)
                        {
                            // the query will exceed the max postpone time in the next retry
                            submit(query);
                        }
                        else
                        {
                            // give the query a chance to retry
                            pendingQueueRe.put(query);
                        }
                        it.remove();
                    }
                } catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        });
        this.relaxedRetryService.shutdown();

        this.bestEffortSubmitService.submit(() -> {
            while (running)
            {
                ReceivedQuery query = null;
                try
                {
                    query = pendingQueueBe.poll(60, TimeUnit.SECONDS);
                    if (query != null)
                    {
                        checkArgument(query.request.getExecutionHint() == ExecutionHint.BEST_OF_EFFORT,
                                "pending queue should only contain cost-effective queries");
                        boolean idle = query.engine == QueryEngine.NATIVE
                                ? runningQueries.values().stream().noneMatch(q -> q.engine == QueryEngine.NATIVE)
                                : scheduler().getQueryConcurrency().mppConcurrency == 0;
                        if (idle)
                        {
                            // submit the query if there is no other query running in the selected engine
                            submit(query);
                        }
                        else
                        {
                            // put the query back to the best-effort pending queue if other queries are running in the selected engine
                            pendingQueueBe.put(query);
                            TimeUnit.SECONDS.sleep(1);
                        }
                    }
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                    return;
                }
                catch (QueryScheduleException | RuntimeException e)
                {
                    if (query != null) fail(query, e);
                }
            }
        });
        this.bestEffortSubmitService.shutdown();

        maintenance.scheduleWithFixedDelay(() -> {
            long now = System.currentTimeMillis();
            queryResults.forEach((token, response) -> {
                if (now - response.getFinishTimestampMs() >= QUERY_RESULT_CLEAR_DELAY_MS)
                {
                    finishedQueries.put(token, token);
                    queryResults.remove(token, response);
                }
            });
        }, QUERY_RESULT_CLEAR_INTERVAL_MS, QUERY_RESULT_CLEAR_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    /** Resolve the engine before assigning a token or touching either queue. */
    public SubmitQueryResponse submitQuery(SubmitQueryRequest request)
    {
        final QueryEngine engine;
        try
        {
            engine = router.resolve(request);
        }
        catch (IllegalArgumentException e)
        {
            return new SubmitQueryResponse(ErrorCode.QUERY_SERVER_BAD_REQUEST, e.getMessage(), null);
        }

        String token = UUID.randomUUID().toString();
        ReceivedQuery query = new ReceivedQuery(engine, token, request, System.currentTimeMillis());
        switch (request.getExecutionHint())
        {
            case RELAXED: pendingQueueRe.add(query); break;
            case BEST_OF_EFFORT: pendingQueueBe.add(query); break;
            case IMMEDIATE: submit(query); break;
            default: throw new QueryServerException("unknown query execution hint " + request.getExecutionHint());
        }
        SubmitQueryResponse accepted = new SubmitQueryResponse(ErrorCode.SUCCESS, "", token);
        accepted.setEngine(engine);
        return accepted;
    }

    public boolean cancelNative(String token)
    {
        if (token == null || token.trim().isEmpty()) return false;
        // Only remove requests still owned by a queue. Never race two finish() calls.
        if (removePendingNative(pendingQueueRe, token) || removePendingNative(pendingQueueBe, token))
            return true;
        return router.cancelNative(token);
    }

    private boolean removePendingNative(LinkedBlockingQueue<ReceivedQuery> queue, String token)
    {
        for (ReceivedQuery query : queue)
        {
            if (query.engine == QueryEngine.NATIVE && query.traceToken.equals(token) && queue.remove(query))
            {
                fail(query, new CancellationException("Native query cancelled before execution"));
                return true;
            }
        }
        return false;
    }

    private void submit(ReceivedQuery query)
    {
        runningQueries.put(query.traceToken, query);
        try
        {
            executeService.execute(() -> {
                try
                {
                    GetQueryResultResponse result = router.execute(query.engine, query.request,
                            query.traceToken, query.receivedTimeMs);
                    finish(query, result);
                }
                catch (Exception | LinkageError | java.util.ServiceConfigurationError failure)
                {
                    fail(query, failure);
                }
            });
        }
        catch (RejectedExecutionException e)
        {
            fail(query, e);
        }
    }

    private void fail(ReceivedQuery query, Throwable failure)
    {
        String message = failure.getMessage();
        if (message == null || message.trim().isEmpty()) message = failure.getClass().getSimpleName();
        GetQueryResultResponse result = new GetQueryResultResponse(ErrorCode.QUERY_SERVER_EXECUTE_FAILED, message);
        result.setFinishTimestampMs(System.currentTimeMillis());
        result.setExecutionHint(query.request.getExecutionHint());
        finish(query, result);
        log.error("Query {} failed on {}", query.traceToken, query.engine, failure);
    }

    private void finish(ReceivedQuery query, GetQueryResultResponse result)
    {
        result.setEngine(query.engine);
        // Publish first. A completed token must never temporarily look pending.
        queryResults.put(query.traceToken, result);
        runningQueries.remove(query.traceToken);
    }

    @PreDestroy
    public void shutdown()
    {
        this.running = false;
        this.relaxedSubmitService.shutdownNow();
        this.relaxedRetryService.shutdownNow();
        this.bestEffortSubmitService.shutdownNow();
        maintenance.shutdownNow();
        if (queryScheduleService != null) queryScheduleService.shutdown();
        // Reject new work and let the coordinator roll back before interrupting execution threads.
        this.executeService.shutdown();
        router.drainNativeQueries();
        this.executeService.shutdownNow();
    }

    public int getNumPendingQueries()
    {
        return pendingQueueRe.size() + pendingQueueRe2nd.size() + pendingQueueBe.size();
    }

    public int getNumRunningQueries()
    {
        return this.runningQueries.size();
    }

    public QueryStatus getQueryStatus(String traceToken)
    {
        if (this.queryResults.containsKey(traceToken) || this.finishedQueries.containsKey(traceToken))
        {
            return QueryStatus.FINISHED;
        }
        if (this.runningQueries.containsKey(traceToken))
        {
            return QueryStatus.RUNNING;
        }
        return QueryStatus.PENDING;
    }

    /**
     * Get the query result of a query with the trace token.
     * @param traceToken the trace token of the query
     * @return null if the query result is not found
     */
    public GetQueryResultResponse popQueryResult(String traceToken)
    {
        GetQueryResultResponse result = queryResults.get(traceToken);
        if (result != null && result.getErrorCode() == ErrorCode.SUCCESS)
            router.refreshCosts(traceToken, result, maintenance);
        return result;
    }
}

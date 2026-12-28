/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.server.query;

import io.pixelsdb.pixels.common.server.QueryEngine;
import io.pixelsdb.pixels.common.server.rest.request.SubmitQueryRequest;
import io.pixelsdb.pixels.common.server.rest.response.GetQueryResultResponse;
import io.pixelsdb.pixels.common.turbo.FunctionService;
import io.pixelsdb.pixels.server.coordinator.NativeQueryCoordinator;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Locale;
import java.util.concurrent.ScheduledExecutorService;

/** Resolve once before enqueueing. An execution error never triggers a second engine. */
@Component
public final class QueryRouter
{
    private final QueryEngine defaultEngine;
    private final NativeQueryRunner nativeRunner;
    private final NativeQueryCoordinator coordinator;
    private final TrinoQueryRunner trinoRunner;
    private final boolean trinoCostEnabled;

    public QueryRouter(@Value("${pixels.query.default-engine:trino}") String engine,
                       @Value("${pixels.query.native-platform:local}") String platform,
                       @Value("${pixels.query.trino-cost-enabled:true}") boolean trinoCostEnabled,
                       NativeQueryCoordinator coordinator)
    {
        this.coordinator = coordinator;
        defaultEngine = parseEngine(engine);
        this.trinoCostEnabled = trinoCostEnabled;
        trinoRunner = new TrinoQueryRunner(trinoCostEnabled);
        FunctionService service = FunctionService.from(platform.trim());
        if (service != FunctionService.local && service != FunctionService.lambda)
            throw new IllegalArgumentException("pixels.query.native-platform must be local or lambda");
        nativeRunner = new NativeQueryRunner(service, coordinator);
    }

    private static QueryEngine parseEngine(String name)
    {
        try { return QueryEngine.valueOf(name.trim().toUpperCase(Locale.ROOT)); }
        catch (IllegalArgumentException e)
        {
            throw new IllegalArgumentException("engine must be trino or native");
        }
    }

    public QueryEngine resolve(SubmitQueryRequest request)
    {
        if (request == null || request.getQuery() == null || request.getQuery().trim().isEmpty())
            throw new IllegalArgumentException("query is required");
        if (request.getExecutionHint() == null)
            throw new IllegalArgumentException("executionHint is required");
        if (request.getLimitRows() < 0)
            throw new IllegalArgumentException("limitRows must be non-negative");
        QueryEngine engine = request.getEngine() == null ? defaultEngine : parseEngine(request.getEngine());
        if (engine == QueryEngine.NATIVE && (request.getSchema() == null || request.getSchema().trim().isEmpty()))
            throw new IllegalArgumentException("schema is required for native queries");
        return engine;
    }

    public boolean cancelNative(String token) { return coordinator.cancel(token); }

    public void drainNativeQueries()
    {
        coordinator.shutdown();
    }

    public void refreshCosts(String token, GetQueryResultResponse result, ScheduledExecutorService timer)
    {
        if (trinoCostEnabled && result.getEngine() == QueryEngine.TRINO)
            TrinoQueryCosts.refresh(token, result, timer);
    }

    public GetQueryResultResponse execute(QueryEngine engine, SubmitQueryRequest request,
                                          String traceToken, long receivedTimeMs) throws Exception
    {
        switch (engine)
        {
            case NATIVE: return nativeRunner.execute(request, traceToken, receivedTimeMs);
            case TRINO: return trinoRunner.execute(request, traceToken, receivedTimeMs);
            default: throw new IllegalArgumentException("Unsupported engine " + engine);
        }
    }
}

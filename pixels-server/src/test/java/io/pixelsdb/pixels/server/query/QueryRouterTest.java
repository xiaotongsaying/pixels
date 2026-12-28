/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.server.query;

import io.pixelsdb.pixels.common.server.ExecutionHint;
import io.pixelsdb.pixels.common.server.QueryEngine;
import io.pixelsdb.pixels.common.server.rest.request.SubmitQueryRequest;
import io.pixelsdb.pixels.common.server.rest.response.SubmitQueryResponse;
import io.pixelsdb.pixels.server.controller.QueryManager;
import io.pixelsdb.pixels.server.coordinator.NativeQueryCoordinator;
import io.pixelsdb.pixels.server.coordinator.WorkerCoordinateHost;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class QueryRouterTest
{
    private final NativeQueryCoordinator coordinator =
            new NativeQueryCoordinator(new WorkerCoordinateHost(false, ""));
    private final QueryRouter router = new QueryRouter("trino", "local", true, coordinator);
    private final SubmitQueryRequest request =
            new SubmitQueryRequest("select city from orders", ExecutionHint.IMMEDIATE, 5);

    @Test
    void legacyRequestStillUsesTrino()
    {
        assertEquals(QueryEngine.TRINO, router.resolve(request));
    }

    @Test
    void explicitSelectionOverridesEitherDefault()
    {
        request.setSchema("demo");
        request.setEngine(" NaTiVe ");
        assertEquals(QueryEngine.NATIVE, router.resolve(request));
        QueryRouter nativeDefault = new QueryRouter("native", "local", false, coordinator);
        request.setEngine(null);
        assertEquals(QueryEngine.NATIVE, nativeDefault.resolve(request));
        request.setEngine("TRINO");
        assertEquals(QueryEngine.TRINO, nativeDefault.resolve(request));
    }

    @Test
    void invalidEngineOrMissingSchemaNeverEntersAQueue()
    {
        QueryManager manager = new QueryManager(router);
        try
        {
            request.setExecutionHint(ExecutionHint.RELAXED);
            for (String engine : new String[]{"", "lambda", "other", "native"})
            {
                request.setEngine(engine);
                SubmitQueryResponse response = manager.submitQuery(request);
                assertNotEquals(0, response.getErrorCode());
                assertNull(response.getTraceToken());
            }
            assertEquals(0, manager.getNumPendingQueries());
            assertEquals(0, manager.getNumRunningQueries());
        }
        finally
        {
            manager.shutdown();
        }
    }

    @Test
    void rejectsInvalidRequests()
    {
        request.setLimitRows(-1);
        assertThrows(IllegalArgumentException.class, () -> router.resolve(request));
        request.setLimitRows(0);
        assertEquals(QueryEngine.TRINO, router.resolve(request));
        request.setQuery(" ");
        assertThrows(IllegalArgumentException.class, () -> router.resolve(request));
        request.setQuery("select 1");
        request.setExecutionHint(null);
        assertThrows(IllegalArgumentException.class, () -> router.resolve(request));
    }

    @Test
    void invalidConfigurationFailsAtStartup()
    {
        assertThrows(IllegalArgumentException.class, () -> new QueryRouter("auto", "local", false, coordinator));
        assertThrows(IllegalArgumentException.class, () -> new QueryRouter("native", "vhive", false, coordinator));
    }
}

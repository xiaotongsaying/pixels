/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.daemon.transaction;

import io.pixelsdb.pixels.common.transaction.TransContext;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class TransContextManagerTest
{
    @Test
    void traceBindingReleasesOnlyAnAcquiredLock()
    {
        TransContextManager manager = TransContextManager.Instance();
        long id = Long.MAX_VALUE - 1;
        String token = UUID.randomUUID().toString();
        assertFalse(manager.bindExternalTraceId(id, token));
        TransContext context = new TransContext(id, 1, System.currentTimeMillis(), 60000, false);
        manager.addTransContext(context);
        try
        {
            assertTrue(manager.bindExternalTraceId(id, token));
            assertSame(context, manager.getTransContext(token));
        }
        finally
        {
            manager.setTransRollback(id);
        }
        assertNull(manager.getTransContext(token));
    }
}

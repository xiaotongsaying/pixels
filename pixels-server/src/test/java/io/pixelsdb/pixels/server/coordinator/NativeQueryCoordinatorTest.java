/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.server.coordinator;

import io.pixelsdb.pixels.nativequery.execution.NativeQueryControl;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class NativeQueryCoordinatorTest
{
    @Test
    void tokensAreIsolatedAndShutdownDrainsBeforeReturning() throws Exception
    {
        WorkerCoordinateHost host = new WorkerCoordinateHost(false, "");
        host.start();
        assertEquals(-1, host.port());
        NativeQueryCoordinator coordinator = new NativeQueryCoordinator(host);
        NativeQueryControl first = coordinator.admit("one");
        assertThrows(IllegalStateException.class, () -> coordinator.admit("one"));
        NativeQueryControl other = coordinator.admit("two");
        assertTrue(coordinator.cancel("one"));
        assertFalse(coordinator.cancel("missing"));
        assertEquals(NativeQueryControl.Phase.PLANNING, other.phase());
        coordinator.release("one", first);
        assertFalse(coordinator.cancel("one"));

        CompletableFuture<Void> stopped = CompletableFuture.runAsync(coordinator::shutdown);
        try
        {
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (other.phase() != NativeQueryControl.Phase.CANCELLING && System.nanoTime() < end)
                Thread.sleep(5);
            assertEquals(NativeQueryControl.Phase.CANCELLING, other.phase());
            assertFalse(stopped.isDone());
            assertThrows(IllegalStateException.class, () -> coordinator.admit("three"));
        }
        finally
        {
            coordinator.release("two", other);
        }
        stopped.get(5, TimeUnit.SECONDS);
    }

    @Test
    void configuredHostMustHaveStarted()
    {
        WorkerCoordinateHost host = new WorkerCoordinateHost(new InetSocketAddress("127.0.0.1", 0));
        NativeQueryCoordinator coordinator = new NativeQueryCoordinator(host);
        assertThrows(IllegalStateException.class, () -> coordinator.admit("one"));
    }
}

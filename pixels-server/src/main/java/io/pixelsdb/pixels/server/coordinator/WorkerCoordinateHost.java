/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.server.coordinator;

import io.pixelsdb.pixels.common.utils.ConfigFactory;
import io.pixelsdb.pixels.planner.coordinate.WorkerCoordinateServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.InetAddress;

/** Process-scoped gRPC listener. No request or individual connector owns its lifetime. */
@Component
public final class WorkerCoordinateHost
{
    private static final Logger log = LoggerFactory.getLogger(WorkerCoordinateHost.class);
    private final InetSocketAddress address;
    private WorkerCoordinateServer server;

    @Autowired
    public WorkerCoordinateHost(@Value("${pixels.query.worker-coordinate-enabled:true}") boolean enabled,
                                @Value("${pixels.query.worker-bind-address:}") String bind)
    {
        ConfigFactory config = ConfigFactory.Instance();
        if (!enabled || !ownsListener(config.getProperty("worker.coordinate.server.owner"),
                config.getProperty("executor.exchange.method")))
        {
            address = null;
            return;
        }
        String host = bind.trim().isEmpty() ? config.getProperty("worker.coordinate.server.host") : bind.trim();
        if (host == null || host.trim().isEmpty()) throw new IllegalArgumentException("Missing worker bind address");
        int port = Integer.parseInt(config.getProperty("worker.coordinate.server.port"));
        if (port <= 0) throw new IllegalArgumentException("Invalid worker coordination port");
        address = new InetSocketAddress(host, port);
    }

    WorkerCoordinateHost(InetSocketAddress address) { this.address = address; }

    static boolean ownsListener(String owner, String exchange)
    {
        // Older deployments without the setting keep their in-JVM stream registry.
        if (owner == null) return !"stream".equalsIgnoreCase(exchange);
        if ("pixels-server".equalsIgnoreCase(owner.trim())) return true;
        if ("trino".equalsIgnoreCase(owner.trim())) return false;
        throw new IllegalArgumentException("worker.coordinate.server.owner must be pixels-server or trino");
    }

    @PostConstruct
    public synchronized void start() throws IOException
    {
        if (address == null)
        {
            log.info("Worker coordination disabled here (explicit opt-out or Trino host)");
            return;
        }
        if (server != null) return;
        WorkerCoordinateServer candidate = new WorkerCoordinateServer(address);
        try
        {
            candidate.start();
            server = candidate;
            log.info("Hosting WorkerCoordinateServer on {}:{}", address.getHostString(), server.getPort());
        }
        catch (IOException | RuntimeException failure)
        {
            candidate.shutdown();
            throw new IOException("Cannot host WorkerCoordinateServer at " + address, failure);
        }
    }

    synchronized void checkReady()
    {
        if (address != null && (server == null || !server.isRunning()))
            throw new IllegalStateException("WorkerCoordinateServer is unavailable");
    }

    synchronized InetSocketAddress localEndpoint()
    {
        checkReady();
        if (address == null) return null;
        InetAddress host = address.getAddress();
        if (host.isAnyLocalAddress()) host = InetAddress.getLoopbackAddress();
        return new InetSocketAddress(host, server.getPort());
    }

    synchronized int port() { return server == null ? -1 : server.getPort(); }

    @PreDestroy
    public synchronized void shutdown()
    {
        if (server == null) return;
        server.shutdown();
        server = null;
        log.info("WorkerCoordinateServer stopped");
    }
}

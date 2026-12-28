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
package io.pixelsdb.pixels.planner.coordinate;

import io.grpc.ServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.pixelsdb.pixels.common.server.Server;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * @author hank
 * @create 2023-08-02
 */
public class WorkerCoordinateServer implements Server
{
    private static final Logger log = LogManager.getLogger(WorkerCoordinateServer.class);

    private volatile boolean running;
    private final io.grpc.Server rpcServer;

    public WorkerCoordinateServer(int port)
    {
        checkArgument(port > 0 && port <= 65535, "illegal rpc port");
        this.rpcServer = ServerBuilder.forPort(port)
                .addService(new WorkerCoordinateServiceImpl()).build();
    }

    /** Bind only the configured interface. Port zero is useful for isolated tests. */
    public WorkerCoordinateServer(InetSocketAddress address)
    {
        this.rpcServer = NettyServerBuilder.forAddress(address)
                .addService(new WorkerCoordinateServiceImpl()).build();
    }

    /** Return only after the bind succeeds, propagating failures to the process owner. */
    public synchronized void start() throws IOException
    {
        if (isRunning()) return;
        if (rpcServer.isShutdown()) throw new IllegalStateException("server already closed");
        rpcServer.start();
        running = true;
    }

    public int getPort() { return rpcServer.getPort(); }

    @Override
    public boolean isRunning()
    {
        return running && !rpcServer.isShutdown();
    }

    @Override
    public synchronized void shutdown()
    {
        if (rpcServer.isShutdown()) return;
        running = false;
        try
        {
            if (!rpcServer.shutdown().awaitTermination(5, TimeUnit.SECONDS))
                rpcServer.shutdownNow();
        }
        catch (InterruptedException e)
        {
            rpcServer.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /** Retained for legacy Runnable hosts. */
    @Override
    public void run()
    {
        try
        {
            start();
            rpcServer.awaitTermination();
        }
        catch (IOException e)
        {
            log.error("Unable to bind worker coordinator", e);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
        finally
        {
            shutdown();
        }
    }
}

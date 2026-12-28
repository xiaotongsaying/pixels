/* Copyright 2026 PixelsDB. Licensed under AGPL-3.0-or-later; see LICENSE. */
package io.pixelsdb.pixels.nativequery.physical;

import io.grpc.Context;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.pixelsdb.pixels.common.metadata.MetadataService;
import io.pixelsdb.pixels.common.transaction.TransService;
import io.pixelsdb.pixels.daemon.MetadataProto;
import io.pixelsdb.pixels.daemon.MetadataServiceGrpc;
import io.pixelsdb.pixels.daemon.TransProto;
import io.pixelsdb.pixels.daemon.TransServiceGrpc;

import java.util.concurrent.TimeUnit;
import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** Actual loopback gRPC endpoints that can accept requests without ever replying. */
final class StallingPlanningRpcServer implements AutoCloseable
{
    private static final AtomicLong NEXT_ID = new AtomicLong(90000);
    final long transId = NEXT_ID.incrementAndGet();
    final AtomicInteger rollbacks = new AtomicInteger();
    final AtomicInteger metadataCalls = new AtomicInteger();
    final AtomicLong rollbackBudgetMillis = new AtomicLong();
    final AtomicLong metadataBudgetMillis = new AtomicLong();
    volatile long beginDelayMillis;
    volatile boolean stallBegin;
    volatile boolean stallCommit;
    volatile boolean stallRollback;
    private final Server server;
    final MetadataService metadata;
    final TransService transactions;

    StallingPlanningRpcServer() throws Exception
    {
        server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new TransServiceGrpc.TransServiceImplBase()
        {
            @Override
            public void beginTrans(TransProto.BeginTransRequest request,
                                   StreamObserver<TransProto.BeginTransResponse> observer)
            {
                if (stallBegin) return;
                try { Thread.sleep(beginDelayMillis); }
                catch (InterruptedException interrupted)
                {
                    Thread.currentThread().interrupt();
                    observer.onError(io.grpc.Status.CANCELLED.withCause(interrupted).asRuntimeException());
                    return;
                }
                observer.onNext(TransProto.BeginTransResponse.newBuilder()
                        .setTransId(transId).setTimestamp(88).build());
                observer.onCompleted();
            }

            @Override
            public void commitTrans(TransProto.CommitTransRequest request,
                                    StreamObserver<TransProto.CommitTransResponse> observer)
            {
                if (stallCommit) return;
                observer.onNext(TransProto.CommitTransResponse.newBuilder().build());
                observer.onCompleted();
            }

            @Override
            public void rollbackTrans(TransProto.RollbackTransRequest request,
                                      StreamObserver<TransProto.RollbackTransResponse> observer)
            {
                rollbacks.incrementAndGet();
                if (Context.current().getDeadline() != null)
                    rollbackBudgetMillis.set(Context.current().getDeadline().timeRemaining(TimeUnit.MILLISECONDS));
                if (stallRollback) return;
                observer.onNext(TransProto.RollbackTransResponse.newBuilder().build());
                observer.onCompleted();
            }
        }).addService(new MetadataServiceGrpc.MetadataServiceImplBase()
        {
            @Override
            public void getTable(MetadataProto.GetTableRequest request,
                                 StreamObserver<MetadataProto.GetTableResponse> observer)
            {
                metadataCalls.incrementAndGet();
                if (Context.current().getDeadline() != null)
                    metadataBudgetMillis.set(Context.current().getDeadline().timeRemaining(TimeUnit.MILLISECONDS));
                // No reply: only a real RPC deadline can release the blocking client.
            }
        }).build().start();
        metadata = MetadataService.CreateInstance("127.0.0.1", server.getPort());
        transactions = TransService.CreateInstance("127.0.0.1", server.getPort());
    }

    @Override
    public void close() throws Exception
    {
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }
}

package org.tsdb.cluster;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.tsdb.proto.Empty;
import org.tsdb.proto.ReplicateRequest;
import org.tsdb.proto.ReplicationAck;
import org.tsdb.proto.ReplicationServiceGrpc;
import org.tsdb.wal.WalEntry;
import org.tsdb.wal.WalPosition;

public final class GrpcReplicationTransport implements ReplicationTransport {
    private final String leaderAddr;
    private final Function<String, ManagedChannel> channels;

    public GrpcReplicationTransport(String leaderAddr) {
        this(leaderAddr, addr -> ManagedChannelBuilder.forTarget(addr).usePlaintext().build());
    }

    public GrpcReplicationTransport(String leaderAddr, Function<String, ManagedChannel> channels) {
        this.leaderAddr = Objects.requireNonNull(leaderAddr, "leaderAddr");
        this.channels = Objects.requireNonNull(channels, "channels");
    }

    @Override
    public Session connect(String followerId, WalPosition after) {
        ManagedChannel channel = channels.apply(leaderAddr);
        try {
            ReplicateRequest.Builder request = ReplicateRequest.newBuilder().setFollowerId(followerId);
            if (after != null) request.setAfter(ClusterProtoMapper.toProto(after));
            Iterator<org.tsdb.proto.WalEntry> entries = ReplicationServiceGrpc.newBlockingStub(channel)
                    .replicate(request.build());
            AckObserver ackObserver = new AckObserver();
            StreamObserver<ReplicationAck> acks = ReplicationServiceGrpc.newStub(channel).ack(ackObserver);
            return new GrpcSession(channel, followerId, entries, acks, ackObserver);
        } catch (RuntimeException e) {
            closeChannel(channel);
            throw e;
        }
    }

    private static final class GrpcSession implements Session {
        private final ManagedChannel channel;
        private final String followerId;
        private final Iterator<org.tsdb.proto.WalEntry> source;
        private final StreamObserver<ReplicationAck> acks;
        private final AckObserver ackObserver;
        private boolean closed;

        private GrpcSession(ManagedChannel channel, String followerId, Iterator<org.tsdb.proto.WalEntry> source,
                            StreamObserver<ReplicationAck> acks, AckObserver ackObserver) {
            this.channel = channel;
            this.followerId = followerId;
            this.source = source;
            this.acks = acks;
            this.ackObserver = ackObserver;
        }

        @Override
        public Iterator<WalEntry> entries() {
            return new Iterator<>() {
                @Override public boolean hasNext() { return source.hasNext(); }
                @Override public WalEntry next() { return ClusterProtoMapper.entry(source.next()); }
            };
        }

        @Override
        public void ack(ReplicationProgress progress) {
            if (ackObserver.failure != null) throw ackObserver.failure;
            if (progress.applied() == null) return;
            acks.onNext(ReplicationAck.newBuilder()
                    .setFollowerId(followerId)
                    .setApplied(ClusterProtoMapper.toProto(progress.applied()))
                    .setAppliedMaxTs(progress.appliedMaxTs())
                    .build());
        }

        @Override
        public void close() {
            if (closed) return;
            closed = true;
            try {
                acks.onCompleted();
            } catch (StatusRuntimeException ignored) {
            }
            closeChannel(channel);
        }
    }

    private static final class AckObserver implements StreamObserver<Empty> {
        private volatile StatusRuntimeException failure;
        @Override public void onNext(Empty value) {}
        @Override public void onCompleted() {}
        @Override public void onError(Throwable error) {
            failure = error instanceof StatusRuntimeException status
                    ? status : Status.UNKNOWN.withCause(error).asRuntimeException();
        }
    }

    private static void closeChannel(ManagedChannel channel) {
        channel.shutdownNow();
        try {
            channel.awaitTermination(1, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}

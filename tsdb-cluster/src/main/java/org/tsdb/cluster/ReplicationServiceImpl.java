package org.tsdb.cluster;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;
import org.tsdb.proto.ClusterState;
import org.tsdb.proto.Empty;
import org.tsdb.proto.FollowerState;
import org.tsdb.proto.ReplicateRequest;
import org.tsdb.proto.ReplicationAck;
import org.tsdb.proto.ReplicationServiceGrpc;
import org.tsdb.proto.SetLeaderRequest;
import org.tsdb.wal.WalEntry;
import org.tsdb.wal.WalPosition;

public final class ReplicationServiceImpl extends ReplicationServiceGrpc.ReplicationServiceImplBase {
    private final ClusterRuntime runtime;
    private final Map<String, ClusterController.FollowerProgress> followers = new ConcurrentHashMap<>();

    public ReplicationServiceImpl(ClusterRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
    }

    @Override
    public void replicate(ReplicateRequest request, StreamObserver<org.tsdb.proto.WalEntry> output) {
        if (!runtime.isLeader()) {
            output.onError(Status.FAILED_PRECONDITION.withDescription("not a leader").asRuntimeException());
            return;
        }
        String followerId = request.getFollowerId();
        if (followerId.isBlank()) {
            output.onError(Status.INVALID_ARGUMENT.withDescription("follower_id is required").asRuntimeException());
            return;
        }
        WalPosition after = request.hasAfter() ? ClusterProtoMapper.position(request.getAfter()) : null;
        ServerCallStreamObserver<org.tsdb.proto.WalEntry> call =
                (ServerCallStreamObserver<org.tsdb.proto.WalEntry>) output;
        ReentrantLock readyLock = new ReentrantLock();
        Condition ready = readyLock.newCondition();
        call.setOnReadyHandler(() -> {
            readyLock.lock();
            try {
                ready.signalAll();
            } finally {
                readyLock.unlock();
            }
        });
        runtime.hub().connected(followerId, after);
        update(followerId, null, Long.MIN_VALUE, true);
        try {
            while (!call.isCancelled()) {
                WalPosition from = after == null ? new WalPosition(1, 0) : after;
                try (Stream<WalEntry> entries = runtime.db().wal().readFrom(from)) {
                    for (WalEntry entry : (Iterable<WalEntry>) entries::iterator) {
                        if (after != null && entry.position().compareTo(after) <= 0) continue;
                        awaitReady(call, readyLock, ready);
                        output.onNext(ClusterProtoMapper.toProto(entry));
                        after = entry.position();
                    }
                } catch (IllegalArgumentException | IllegalStateException e) {
                    throw Status.FAILED_PRECONDITION
                            .withDescription("resync required: " + e.getMessage()).asRuntimeException();
                }
                runtime.hub().awaitAppendedAfter(after == null ? new WalPosition(0, 0) : after, 1000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            call.onError(Status.CANCELLED.withDescription("replication interrupted").asRuntimeException());
        } catch (StatusRuntimeException e) {
            if (!call.isCancelled()) call.onError(e);
        } catch (RuntimeException e) {
            if (!call.isCancelled()) call.onError(Status.INTERNAL.withCause(e).asRuntimeException());
        } finally {
            runtime.hub().disconnected(followerId);
            ClusterController.FollowerProgress previous = followers.get(followerId);
            if (previous != null) {
                update(followerId, previous.applied(), previous.appliedMaxTs(), false);
            }
        }
    }

    private static void awaitReady(ServerCallStreamObserver<?> call, ReentrantLock lock, Condition ready)
            throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (!call.isReady() && !call.isCancelled()) ready.await(100, TimeUnit.MILLISECONDS);
            if (call.isCancelled()) throw Status.CANCELLED.asRuntimeException();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public StreamObserver<ReplicationAck> ack(StreamObserver<Empty> response) {
        return new StreamObserver<>() {
            @Override
            public void onNext(ReplicationAck ack) {
                if (!ack.hasApplied()) return;
                WalPosition applied = ClusterProtoMapper.position(ack.getApplied());
                runtime.hub().onAck(ack.getFollowerId(), applied, ack.getAppliedMaxTs());
                update(ack.getFollowerId(), applied, ack.getAppliedMaxTs(), true);
            }

            @Override public void onError(Throwable error) {}

            @Override
            public void onCompleted() {
                response.onNext(Empty.getDefaultInstance());
                response.onCompleted();
            }
        };
    }

    @Override
    public void promote(Empty request, StreamObserver<Empty> response) {
        try {
            runtime.promote();
            response.onNext(Empty.getDefaultInstance());
            response.onCompleted();
        } catch (RuntimeException e) {
            response.onError(Status.FAILED_PRECONDITION.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void setLeader(SetLeaderRequest request, StreamObserver<Empty> response) {
        try {
            runtime.setLeader(request.getLeaderId(), request.getLeaderAddr());
            response.onNext(Empty.getDefaultInstance());
            response.onCompleted();
        } catch (RuntimeException e) {
            response.onError(Status.FAILED_PRECONDITION.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void getClusterState(Empty request, StreamObserver<ClusterState> response) {
        ReplicationProgress own = runtime.progress();
        List<ClusterController.FollowerProgress> progress;
        if (runtime.isLeader()) {
            progress = followers.values().stream()
                    .sorted(Comparator.comparing(ClusterController.FollowerProgress::id)).toList();
        } else {
            progress = List.of(new ClusterController.FollowerProgress(
                    runtime.config().nodeId(), runtime.config().selfAddr(), own.applied(), own.appliedMaxTs(),
                    runtime.followerConnected()));
        }
        ClusterController.ClusterState state = ClusterController.clusterState(
                runtime.leaderId(), runtime.leaderAddr(), runtime.db().maxTimestamp(),
                progress);
        ClusterState.Builder result = ClusterState.newBuilder()
                .setLeaderId(state.leaderId())
                .setLeaderAddr(state.leaderAddr())
                .setNodeId(runtime.config().nodeId())
                .setNodeAddr(runtime.config().selfAddr())
                .setAppliedMaxTs(own.appliedMaxTs())
                .setRole(runtime.role().name());
        if (own.applied() != null) result.setApplied(ClusterProtoMapper.toProto(own.applied()));
        for (ClusterController.FollowerState follower : state.followers()) {
            FollowerState.Builder item = FollowerState.newBuilder()
                    .setId(follower.id()).setAddr(follower.addr())
                    .setLagMs(follower.lagMs()).setConnected(follower.connected());
            if (follower.applied() != null) item.setApplied(ClusterProtoMapper.toProto(follower.applied()));
            result.addFollowers(item);
        }
        response.onNext(result.build());
        response.onCompleted();
    }

    private void update(String id, WalPosition applied, long maxTs, boolean connected) {
        followers.compute(id, (ignored, previous) -> new ClusterController.FollowerProgress(
                id,
                previous == null ? runtime.config().peers().getOrDefault(id, "") : previous.addr(),
                applied == null && previous != null ? previous.applied() : applied,
                maxTs == Long.MIN_VALUE && previous != null ? previous.appliedMaxTs() : maxTs,
                connected));
    }
}

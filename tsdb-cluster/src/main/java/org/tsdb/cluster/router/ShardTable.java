package org.tsdb.cluster.router;

import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import org.tsdb.proto.TimeSeriesServiceGrpc;
import org.tsdb.proto.TimeSeriesServiceGrpc.TimeSeriesServiceBlockingStub;
import org.tsdb.proto.TimeSeriesServiceGrpc.TimeSeriesServiceStub;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import io.grpc.Deadline;
import org.tsdb.proto.ClusterState;
import org.tsdb.proto.Empty;
import org.tsdb.proto.ReplicationServiceGrpc;

public final class ShardTable implements ShardReads, AutoCloseable {

    private static final Metadata.Key<String> LEADER_ADDR =
            Metadata.Key.of(
                    "leader-addr", Metadata.ASCII_STRING_MARSHALLER
            );

    private final Map<String, ShardState> shards = new LinkedHashMap<>();
    private final Map<String, ManagedChannel> channels = new HashMap<>();

    private final boolean readFromReplicas;
    private final long timeoutMs;

    private boolean closed;

    public ShardTable(RouterConfig config) {
        this.readFromReplicas = config.readFromReplicas();
        this.timeoutMs = config.queryTimeoutMs();

        for (ShardConfig shard : config.shards()) {
            shards.put(shard.id(), new ShardState(shard));

            channel(shard.leader());

            for (String replica : shard.replicas()) {
                channel(replica);
            }
        }
    }

    private synchronized ManagedChannel channel(String address) {
        if (closed) {
            throw new IllegalStateException("ShardTable is closed");
        }

        return channels.computeIfAbsent(address, addr ->
                ManagedChannelBuilder.forTarget(addr)
                        .usePlaintext()
                        .build()
        );
    }

    private ShardState state(String shardId) {
        ShardState state = shards.get(shardId);

        if (state == null) {
            throw new IllegalArgumentException("Unknown shard: " + shardId);
        }

        return state;
    }

    private boolean discoverLeader(String shardId, String failedAddress) {
        ShardState state = state(shardId);

        List<String> candidates = new ArrayList<>(state.nodes);

        String currentLeader = state.leader.get();

        if (!candidates.contains(currentLeader)) {
            candidates.add(currentLeader);
        }

        Deadline deadline = Deadline.after(
                timeoutMs, TimeUnit.MILLISECONDS
        );

        for (String address : candidates) {
            if (address.equals(failedAddress) || deadline.isExpired()) {
                continue;
            }

            try {
                ClusterState info = ReplicationServiceGrpc
                        .newBlockingStub(channel(address))
                        .withDeadline(deadline)
                        .getClusterState(Empty.getDefaultInstance());

                if ("LEADER".equals(info.getRole())) {
                    updateLeader(shardId, address);
                    return true;
                }
            } catch (StatusRuntimeException ignored) {
                // Узел недоступен — проверяем следующий.
            }
        }

        return false;
    }

    @Override
    public List<String> shardIds() {
        return List.copyOf(shards.keySet());
    }

    @Override
    public List<Channel> readChannels(String shardId) {
        ShardState state = state(shardId);

        List<String> addresses = new ArrayList<>();
        addresses.add(state.leader.get());

        for (String address : state.nodes) {
            if (!addresses.contains(address)) {
                addresses.add(address);
            }
        }

        int start = readFromReplicas
                ? Math.floorMod(
                state.nextReader.getAndIncrement(),
                addresses.size()
        )
                : 0;

        List<Channel> result = new ArrayList<>();

        for (int i = 0; i < addresses.size(); i++) {
            int index = (start + i) % addresses.size();
            result.add(channel(addresses.get(index)));
        }

        return List.copyOf(result);
    }

    public Channel leaderChannel(String shardId) {
        return channel(state(shardId).leader.get());
    }

    public TimeSeriesServiceBlockingStub leaderStub(String shardId) {
        return TimeSeriesServiceGrpc
                .newBlockingStub(leaderChannel(shardId))
                .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS);
    }

    public TimeSeriesServiceStub leaderAsyncStub(String shardId) {
        return TimeSeriesServiceGrpc.newStub(leaderChannel(shardId));
    }

    public void updateLeader(String shardId, String address) {
        if (address == null || address.isBlank()) {
            throw new IllegalArgumentException("Invalid leader address");
        }

        ShardState state = state(shardId);
        channel(address);
        state.leader.set(address);
    }

    public boolean updateLeaderFromRedirect(
            String shardId, StatusRuntimeException error
    ) {
        if (error.getStatus().getCode()
                != Status.Code.FAILED_PRECONDITION) {
            return false;
        }

        Metadata trailers = error.getTrailers();

        if (trailers == null) {
            return false;
        }

        String address = trailers.get(LEADER_ADDR);

        if (address == null || address.isBlank()) {
            return false;
        }

        updateLeader(shardId, address);
        return true;
    }

    public <T> T withLeaderRetry(
            String shardId,
            Function<TimeSeriesServiceBlockingStub, T> operation
    ) {
        String attemptedLeader = state(shardId).leader.get();

        try {
            return operation.apply(
                    TimeSeriesServiceGrpc
                            .newBlockingStub(channel(attemptedLeader))
                            .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
            );
        } catch (StatusRuntimeException error) {

            boolean switched = updateLeaderFromRedirect(shardId, error);

            if (!switched && error.getStatus().getCode()
                    == Status.Code.UNAVAILABLE) {
                switched = discoverLeader(shardId, attemptedLeader);
            }

            if (!switched) {
                throw error;
            }

            return operation.apply(leaderStub(shardId));
        }
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }

        closed = true;

        for (ManagedChannel channel : channels.values()) {
            channel.shutdownNow();
        }

        channels.clear();
    }

    private static final class ShardState {

        private final AtomicReference<String> leader;
        private final List<String> nodes;
        private final AtomicInteger nextReader = new AtomicInteger();

        private ShardState(ShardConfig config) {
            leader = new AtomicReference<>(config.leader());

            List<String> addresses = new ArrayList<>();
            addresses.add(config.leader());
            addresses.addAll(config.replicas());

            nodes = List.copyOf(addresses);
        }
    }
}
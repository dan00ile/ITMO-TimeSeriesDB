package org.tsdb.cluster;

import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.tsdb.proto.ClusterState;
import org.tsdb.proto.Empty;
import org.tsdb.proto.ReplicationServiceGrpc;
import org.tsdb.proto.SetLeaderRequest;
import org.tsdb.wal.WalPosition;

public final class LeaderElector implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(LeaderElector.class.getName());
    private final NodeConfig config;
    private final ClusterRuntime runtime;
    private final Function<String, ManagedChannel> channelFactory;
    private final Map<String, ManagedChannel> channels = new HashMap<>();
    private final ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "tsdb-election");
        thread.setDaemon(true);
        return thread;
    });
    private long failedSince;

    public LeaderElector(NodeConfig config, ClusterRuntime runtime,
                         Function<String, ManagedChannel> channelFactory) {
        this.config = config;
        this.runtime = runtime;
        this.channelFactory = channelFactory;
    }

    public void start() {
        worker.scheduleWithFixedDelay(this::pollSafely, config.election().pollIntervalMs(),
                config.election().pollIntervalMs(), TimeUnit.MILLISECONDS);
    }

    private void pollSafely() {
        try {
            poll();
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "leader election check failed: {0}", e.getMessage());
        }
    }

    private void poll() {
        if (!runtime.isLeader()) {
            ClusterState leader = status(runtime.leaderAddr());
            if (leader != null) {
                failedSince = 0;
                if (!leader.getLeaderAddr().isBlank()
                        && !leader.getLeaderAddr().equals(runtime.leaderAddr())) {
                    runtime.setLeader(leader.getLeaderId(), leader.getLeaderAddr());
                }
                return;
            }
            long now = System.nanoTime();
            if (failedSince == 0) failedSince = now;
            if (TimeUnit.NANOSECONDS.toMillis(now - failedSince) < config.election().failureTimeoutMs()) return;
            elect();
        }
    }

    private void elect() {
        List<NodeView> reachable = new ArrayList<>();
        ReplicationProgress ownProgress = runtime.progress();
        reachable.add(new NodeView(config.nodeId(), config.selfAddr(), ownProgress));
        for (Map.Entry<String, String> peer : config.peers().entrySet()) {
            if (peer.getKey().equals(config.nodeId())) continue;
            ClusterState state = status(peer.getValue());
            if (state == null) continue;
            if ("LEADER".equals(state.getRole())) {
                runtime.setLeader(state.getNodeId(), state.getNodeAddr());
                failedSince = 0;
                return;
            }
            WalPosition applied = state.hasApplied() ? ClusterProtoMapper.position(state.getApplied()) : null;
            reachable.add(new NodeView(state.getNodeId(), state.getNodeAddr(),
                    new ReplicationProgress(applied, state.getAppliedMaxTs())));
        }
        int quorum = config.peers().size() / 2 + 1;
        if (reachable.size() < quorum) return;
        NodeView selected = reachable.stream().min(LeaderElector::compare).orElseThrow();
        if (!selected.id().equals(config.nodeId())) return;

        runtime.promote();
        LOG.log(System.Logger.Level.INFO, "node {0} elected leader", config.nodeId());
        SetLeaderRequest request = SetLeaderRequest.newBuilder()
                .setLeaderId(config.nodeId()).setLeaderAddr(config.selfAddr()).build();
        for (Map.Entry<String, String> peer : config.peers().entrySet()) {
            if (peer.getKey().equals(config.nodeId())) continue;
            try {
                ReplicationServiceGrpc.newBlockingStub(channel(peer.getValue()))
                        .withDeadlineAfter(config.election().pollIntervalMs(), TimeUnit.MILLISECONDS)
                        .setLeader(request);
            } catch (StatusRuntimeException e) {
                LOG.log(System.Logger.Level.WARNING, "cannot announce leader to {0}: {1}",
                        peer.getKey(), e.getStatus().getCode());
            }
        }
    }

    private static int compare(NodeView left, NodeView right) {
        WalPosition a = left.progress().applied();
        WalPosition b = right.progress().applied();
        if (a == null && b != null) return 1;
        if (a != null && b == null) return -1;
        if (a != null) {
            int byPosition = b.compareTo(a);
            if (byPosition != 0) return byPosition;
        }
        int byTimestamp = Long.compare(right.progress().appliedMaxTs(), left.progress().appliedMaxTs());
        return byTimestamp != 0 ? byTimestamp : left.id().compareTo(right.id());
    }

    private ClusterState status(String address) {
        if (address == null || address.isBlank()) return null;
        try {
            return ReplicationServiceGrpc.newBlockingStub(channel(address))
                    .withDeadlineAfter(config.election().pollIntervalMs(), TimeUnit.MILLISECONDS)
                    .getClusterState(Empty.getDefaultInstance());
        } catch (StatusRuntimeException e) {
            return null;
        }
    }

    private ManagedChannel channel(String address) {
        return channels.computeIfAbsent(address, channelFactory);
    }

    @Override
    public void close() {
        worker.shutdownNow();
        for (ManagedChannel channel : channels.values()) channel.shutdownNow();
        channels.clear();
    }

    private record NodeView(String id, String addr, ReplicationProgress progress) {}
}

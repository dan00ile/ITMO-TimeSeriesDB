package org.tsdb.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.tsdb.cluster.ClusterRuntime;
import org.tsdb.cluster.ElectionConfig;
import org.tsdb.cluster.GrpcReplicationTransport;
import org.tsdb.cluster.NodeConfig;
import org.tsdb.cluster.ReplicationConfig;
import org.tsdb.cluster.ReplicationServiceImpl;
import org.tsdb.cluster.Role;
import org.tsdb.db.DbOptions;
import org.tsdb.db.LocalTimeSeriesDB;
import org.tsdb.proto.Empty;
import org.tsdb.proto.Matcher;
import org.tsdb.proto.QueryRequest;
import org.tsdb.proto.ReplicationServiceGrpc;
import org.tsdb.proto.TimeSeries;
import org.tsdb.proto.TimeSeriesServiceGrpc;
import org.tsdb.proto.WriteRequest;
import org.tsdb.proto.WriteResponse;

class ReplicationIntegrationTest {
    @TempDir Path dir;
    private final String prefix = InProcessServerBuilder.generateName();
    private final Map<String, TestNode> nodes = new HashMap<>();

    @AfterEach
    void closeNodes() {
        for (TestNode node : new ArrayList<>(nodes.values())) node.close();
        nodes.clear();
    }

    @Test
    void replicatesToTwoFollowersAndRejectsFollowerWrite() throws Exception {
        startCluster(ReplicationConfig.DEFAULT, ElectionConfig.DISABLED);
        write("n1", "cpu", 1000, 0.5);
        await(() -> seriesCount("n2", "cpu") == 1 && seriesCount("n3", "cpu") == 1);

        StatusRuntimeException error = org.junit.jupiter.api.Assertions.assertThrows(
                StatusRuntimeException.class, () -> write("n2", "cpu", 2000, 0.7));
        assertEquals(Status.Code.FAILED_PRECONDITION, error.getStatus().getCode());
        assertEquals(address("n1"), Status.trailersFromThrowable(error)
                .get(TimeSeriesServiceImpl.LEADER_ADDR));
        await(() -> ReplicationServiceGrpc.newBlockingStub(channel(address("n1")))
                .getClusterState(Empty.getDefaultInstance()).getFollowersList().stream()
                .filter(f -> f.getConnected()).count() == 2);
    }

    @Test
    void restartedFollowerCatchesUpFromSavedPosition() throws Exception {
        startCluster(ReplicationConfig.DEFAULT, ElectionConfig.DISABLED);
        write("n1", "cpu", 1000, 0.5);
        await(() -> seriesCount("n2", "cpu") == 1);
        nodes.remove("n2").close();

        write("n1", "cpu", 2000, 0.75);
        startNode("n2", Role.FOLLOWER, address("n1"), ReplicationConfig.DEFAULT, ElectionConfig.DISABLED);
        await(() -> sampleCount("n2", "cpu") == 2);
    }

    @Test
    void semiSyncTimesOutButKeepsLeaderWrite() throws Exception {
        startNode("n1", Role.LEADER, address("n1"),
                new ReplicationConfig(ReplicationConfig.Mode.SEMI_SYNC, 1, 50), ElectionConfig.DISABLED);
        StatusRuntimeException error = org.junit.jupiter.api.Assertions.assertThrows(
                StatusRuntimeException.class, () -> write("n1", "cpu", 1000, 0.5));
        assertEquals(Status.Code.DEADLINE_EXCEEDED, error.getStatus().getCode());
        assertEquals(1, nodes.get("n1").db.stats().headSamples());
    }

    @Test
    void promoteAcceptsWritesAndOtherFollowerSwitchesLeader() throws Exception {
        startCluster(ReplicationConfig.DEFAULT, ElectionConfig.DISABLED);
        write("n1", "cpu", 1000, 0.5);
        await(() -> sampleCount("n3", "cpu") == 1);

        nodes.get("n2").runtime.promote();
        nodes.get("n3").runtime.setLeader("n2", address("n2"));
        write("n2", "cpu", 2000, 0.75);
        await(() -> sampleCount("n3", "cpu") == 2);
        assertTrue(nodes.get("n2").runtime.isLeader());
    }

    @Test
    void automaticElectionSelectsFollowerWhenLeaderStops() throws Exception {
        ElectionConfig election = new ElectionConfig(true, 400, 100);
        startCluster(ReplicationConfig.DEFAULT, election);
        write("n1", "cpu", 1000, 0.5);
        await(() -> sampleCount("n2", "cpu") == 1 && sampleCount("n3", "cpu") == 1);
        nodes.remove("n1").close();

        await(() -> nodes.values().stream().anyMatch(node -> node.runtime.isLeader()));
        TestNode leader = nodes.values().stream().filter(node -> node.runtime.isLeader()).findFirst().orElseThrow();
        String leaderId = leader.config.nodeId();
        write(leaderId, "cpu", 2000, 0.75);
        String otherId = leaderId.equals("n2") ? "n3" : "n2";
        await(() -> nodes.get(otherId).runtime.leaderAddr().equals(address(leaderId))
                && sampleCount(otherId, "cpu") == 2);
    }

    private void startCluster(ReplicationConfig replication, ElectionConfig election) throws Exception {
        startNode("n1", Role.LEADER, address("n1"), replication, election);
        startNode("n2", Role.FOLLOWER, address("n1"), replication, election);
        startNode("n3", Role.FOLLOWER, address("n1"), replication, election);
    }

    private void startNode(String id, Role role, String leaderAddr, ReplicationConfig replication,
                           ElectionConfig election) throws Exception {
        Map<String, String> peers = Map.of("n1", address("n1"), "n2", address("n2"), "n3", address("n3"));
        NodeConfig config = new NodeConfig(id, role, "0.0.0.0:2222", leaderAddr, replication, peers, election);
        LocalTimeSeriesDB db = LocalTimeSeriesDB.open(DbOptions.builder(dir.resolve(id))
                .walSyncIntervalMs(0).compactionIntervalMs(0).build());
        ClusterRuntime runtime = new ClusterRuntime(config, db,
                addr -> new GrpcReplicationTransport(addr, this::channel), this::channel);
        Server server = InProcessServerBuilder.forName(address(id))
                .addService(new TimeSeriesServiceImpl(db, runtime))
                .addService(new ReplicationServiceImpl(runtime))
                .build().start();
        TestNode node = new TestNode(config, db, runtime, server);
        nodes.put(id, node);
        runtime.start();
    }

    private WriteResponse write(String node, String metric, long timestamp, double value) {
        WriteRequest request = WriteRequest.newBuilder().addSeries(TimeSeries.newBuilder()
                .addLabels(org.tsdb.proto.Label.newBuilder().setName("__name__").setValue(metric))
                .addSamples(org.tsdb.proto.Sample.newBuilder().setTimestampMs(timestamp).setValue(value))).build();
        return TimeSeriesServiceGrpc.newBlockingStub(channel(address(node)))
                .withDeadlineAfter(2, TimeUnit.SECONDS).write(request);
    }

    private int seriesCount(String node, String metric) {
        return query(node, metric).getSeriesCount();
    }

    private int sampleCount(String node, String metric) {
        return query(node, metric).getSeriesList().stream().mapToInt(TimeSeries::getSamplesCount).sum();
    }

    private org.tsdb.proto.QueryResponse query(String node, String metric) {
        QueryRequest request = QueryRequest.newBuilder()
                .addMatchers(Matcher.newBuilder().setName("__name__").setValue(metric))
                .setStartMs(0).setEndMs(10_000).build();
        return TimeSeriesServiceGrpc.newBlockingStub(channel(address(node)))
                .withDeadlineAfter(2, TimeUnit.SECONDS).query(request);
    }

    private ManagedChannel channel(String address) {
        return InProcessChannelBuilder.forName(address).build();
    }

    private String address(String id) {
        return prefix + "-" + id;
    }

    private static void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("condition not met before deadline");
            TimeUnit.MILLISECONDS.sleep(10);
        }
    }

    private static final class TestNode implements AutoCloseable {
        final NodeConfig config;
        final LocalTimeSeriesDB db;
        final ClusterRuntime runtime;
        final Server server;

        TestNode(NodeConfig config, LocalTimeSeriesDB db, ClusterRuntime runtime, Server server) {
            this.config = config;
            this.db = db;
            this.runtime = runtime;
            this.server = server;
        }

        @Override
        public void close() {
            server.shutdownNow();
            try {
                server.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            runtime.close();
            db.close();
        }
    }
}

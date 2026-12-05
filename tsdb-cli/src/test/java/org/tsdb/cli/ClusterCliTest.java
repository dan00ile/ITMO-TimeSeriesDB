package org.tsdb.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.tsdb.cluster.ClusterRuntime;
import org.tsdb.cluster.GrpcReplicationTransport;
import org.tsdb.cluster.NodeConfig;
import org.tsdb.cluster.ReplicationConfig;
import org.tsdb.cluster.ReplicationServiceImpl;
import org.tsdb.cluster.Role;
import org.tsdb.db.DbOptions;
import org.tsdb.db.LocalTimeSeriesDB;
import org.tsdb.server.TimeSeriesServiceImpl;
import picocli.CommandLine;

class ClusterCliTest {
    @TempDir Path dir;
    private Function<String, ManagedChannel> savedChannels;
    private Node leader;
    private Node follower;
    private String leaderAddr;
    private String followerAddr;

    @BeforeEach
    void start() throws Exception {
        String prefix = InProcessServerBuilder.generateName();
        leaderAddr = prefix + "-leader";
        followerAddr = prefix + "-follower";
        leader = start("n1", Role.LEADER, leaderAddr);
        follower = start("n2", Role.FOLLOWER, leaderAddr);
        savedChannels = Main.channels;
        Main.channels = addr -> InProcessChannelBuilder.forName(addr).build();
    }

    @AfterEach
    void stop() {
        Main.channels = savedChannels;
        follower.close();
        leader.close();
    }

    @Test
    void redirectsWriteAndShowsStateAndPromotes() {
        Result write = run(followerAddr, "write", "cpu", "0.5", "--ts", "1000");
        assertEquals(0, write.code(), write.err());
        assertTrue(write.out().contains("accepted 1"));

        Result state = run(leaderAddr, "cluster-state");
        assertEquals(0, state.code(), state.err());
        assertTrue(state.out().contains("leader n1"));

        Result promote = run(followerAddr, "promote");
        assertEquals(0, promote.code(), promote.err());
        assertTrue(promote.out().contains("promoted"));
        assertTrue(follower.runtime.isLeader());

        Result setLeader = run(leaderAddr, "set-leader",
                "--leader-id", "n2", "--leader-addr", followerAddr);
        assertEquals(0, setLeader.code(), setLeader.err());
        assertEquals(Role.FOLLOWER, leader.runtime.role());
        Result afterFailover = run(followerAddr, "write", "cpu", "0.75", "--ts", "2000");
        assertEquals(0, afterFailover.code(), afterFailover.err());
    }

    private Node start(String id, Role role, String leaderAddress) throws Exception {
        String address = role == Role.LEADER ? leaderAddr : followerAddr;
        NodeConfig config = new NodeConfig(id, role, "0.0.0.0:2222", leaderAddress,
                ReplicationConfig.DEFAULT);
        LocalTimeSeriesDB db = LocalTimeSeriesDB.open(DbOptions.builder(dir.resolve(id))
                .walSyncIntervalMs(0).compactionIntervalMs(0).build());
        ClusterRuntime runtime = new ClusterRuntime(config, db,
                addr -> new GrpcReplicationTransport(addr, a -> InProcessChannelBuilder.forName(a).build()));
        Server server = InProcessServerBuilder.forName(address)
                .addService(new TimeSeriesServiceImpl(db, runtime))
                .addService(new ReplicationServiceImpl(runtime)).build().start();
        runtime.start();
        return new Node(runtime, db, server);
    }

    private static Result run(String address, String... args) {
        StringWriter out = new StringWriter();
        StringWriter err = new StringWriter();
        CommandLine commandLine = Main.commandLine();
        commandLine.setOut(new PrintWriter(out));
        commandLine.setErr(new PrintWriter(err));
        String[] command = new String[args.length + 2];
        command[0] = "--addr";
        command[1] = address;
        System.arraycopy(args, 0, command, 2, args.length);
        int code = commandLine.execute(command);
        return new Result(code, out.toString(), err.toString());
    }

    private record Result(int code, String out, String err) {}

    private static final class Node implements AutoCloseable {
        final ClusterRuntime runtime;
        final LocalTimeSeriesDB db;
        final Server server;

        Node(ClusterRuntime runtime, LocalTimeSeriesDB db, Server server) {
            this.runtime = runtime;
            this.db = db;
            this.server = server;
        }

        @Override public void close() {
            server.shutdownNow();
            runtime.close();
            db.close();
        }
    }
}

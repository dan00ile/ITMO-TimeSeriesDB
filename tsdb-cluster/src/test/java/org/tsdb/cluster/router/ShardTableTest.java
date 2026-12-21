package org.tsdb.cluster.router;

import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import org.tsdb.proto.ClusterState;
import org.tsdb.proto.Empty;
import org.tsdb.proto.ReplicationServiceGrpc;

class ShardTableTest {

    private RouterConfig config(boolean readFromReplicas) {
        return new RouterConfig(
                List.of(new ShardConfig(
                        "s0",
                        "localhost:2222",
                        List.of("localhost:2223")
                )),
                RingConfig.DEFAULT,
                readFromReplicas,
                5000
        );
    }

    @Test
    void roundRobinAndChannelReuse() {
        try (ShardTable table = new ShardTable(config(true))) {
            List<Channel> first = table.readChannels("s0");
            List<Channel> second = table.readChannels("s0");

            assertSame(first.get(0), second.get(1));
            assertSame(first.get(1), second.get(0));
            assertSame(first.get(0), table.leaderChannel("s0"));
        }
    }

    @Test
    void leaderPreferredWhenRoundRobinDisabled() {
        try (ShardTable table = new ShardTable(config(false))) {
            assertSame(
                    table.leaderChannel("s0"),
                    table.readChannels("s0").get(0)
            );

            assertEquals(2, table.readChannels("s0").size());
        }
    }

    @Test
    void redirectsAndRetriesOnce() {
        try (ShardTable table = new ShardTable(config(false))) {
            AtomicInteger attempts = new AtomicInteger();

            String result = table.withLeaderRetry("s0", stub -> {
                if (attempts.incrementAndGet() == 1) {
                    Metadata trailers = new Metadata();

                    trailers.put(
                            Metadata.Key.of(
                                    "leader-addr",
                                    Metadata.ASCII_STRING_MARSHALLER
                            ),
                            "localhost:2223"
                    );

                    throw Status.FAILED_PRECONDITION
                            .asRuntimeException(trailers);
                }

                return stub.getChannel().authority();
            });

            assertEquals(2, attempts.get());
            assertEquals("localhost:2223", result);
        }
    }

    @Test
    void closesChannels() {
        ShardTable table = new ShardTable(config(false));

        ManagedChannel channel =
                (ManagedChannel) table.leaderChannel("s0");

        table.close();

        assertTrue(channel.isShutdown());
    }

    @Test
    void readsYamlConfig(@TempDir Path directory) throws Exception {
        Path path = directory.resolve("router.yml");

        Files.writeString(path, """
                shards:
                  - id: s0
                    leader: localhost:2222
                    replicas: [localhost:2223]
                ring:
                  virtual_nodes: 128
                read_from_replicas: true
                query_timeout_ms: 5000
                """);

        RouterConfig config = RouterConfig.readYaml(path);

        assertEquals(List.of("s0"), config.shardIds());
        assertEquals(128, config.ring().virtualNodes());
        assertTrue(config.readFromReplicas());
        assertEquals(5000, config.queryTimeoutMs());
    }

    @Test
    void discoversLeaderWhenOldLeaderUnavailable() throws Exception {
        Server server = ServerBuilder.forPort(0)
                .addService(new ReplicationServiceGrpc
                        .ReplicationServiceImplBase() {

                    @Override
                    public void getClusterState(
                            Empty request,
                            StreamObserver<ClusterState> response
                    ) {
                        response.onNext(ClusterState.newBuilder()
                                .setRole("LEADER")
                                .build());

                        response.onCompleted();
                    }
                })
                .build()
                .start();

        String newLeader = "localhost:" + server.getPort();

        RouterConfig config = new RouterConfig(
                List.of(new ShardConfig(
                        "s0",
                        "localhost:2222",
                        List.of(newLeader)
                )),
                RingConfig.DEFAULT,
                false,
                5000
        );

        try (ShardTable table = new ShardTable(config)) {
            AtomicInteger attempts = new AtomicInteger();

            String result = table.withLeaderRetry("s0", stub -> {
                if (attempts.incrementAndGet() == 1) {
                    throw Status.UNAVAILABLE.asRuntimeException();
                }

                return stub.getChannel().authority();
            });

            assertEquals(2, attempts.get());
            assertEquals(newLeader, result);
            assertEquals(newLeader, table.leaderChannel("s0").authority());

        } finally {
            server.shutdownNow();
        }
    }
}
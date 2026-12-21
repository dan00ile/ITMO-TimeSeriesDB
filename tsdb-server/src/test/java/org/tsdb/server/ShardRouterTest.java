package org.tsdb.server;

import static org.junit.jupiter.api.Assertions.*;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.tsdb.bench.MetricsGenerator;
import org.tsdb.cluster.router.HashRing;
import org.tsdb.cluster.router.RouterConfig;
import org.tsdb.cluster.router.ShardConfig;
import org.tsdb.cluster.router.ShardRouter;
import org.tsdb.db.DbOptions;
import org.tsdb.db.TimeSeriesDB;
import org.tsdb.model.Labels;
import org.tsdb.model.OutOfOrderSampleException;
import org.tsdb.proto.*;

class ShardRouterTest {
    @TempDir Path dir;
    private final List<TimeSeriesDB> databases = new ArrayList<>();
    private final List<Server> nodes = new ArrayList<>();
    private final List<ShardConfig> shards = new ArrayList<>();
    private ShardRouter router;
    private Server server;
    private ManagedChannel channel;
    private TimeSeriesServiceGrpc.TimeSeriesServiceBlockingStub client;

    @BeforeEach
    void start() throws IOException {
        for (int i = 0; i < 3; i++) addShard();
        startRouter();
    }

    private void addShard() throws IOException {
        String id = "s" + shards.size();
        var db = TimeSeriesDB.open(DbOptions.builder(dir.resolve(id))
                .walSyncIntervalMs(0).compactionIntervalMs(0).build());
        databases.add(db);
        var node = ServerBuilder.forPort(0).addService(new TimeSeriesServiceImpl(db)).build().start();
        nodes.add(node);
        shards.add(new ShardConfig(id, "127.0.0.1:" + node.getPort(), List.of()));
    }

    private void startRouter() throws IOException {
        router = new ShardRouter(new RouterConfig(shards, null, false, 5000));
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .addService(new TimeSeriesServiceImpl(router, router.writes())).build().start();
        channel = InProcessChannelBuilder.forName(name).build();
        client = TimeSeriesServiceGrpc.newBlockingStub(channel);
    }

    private void stopRouter() {
        channel.shutdownNow();
        server.shutdownNow();
        router.close();
    }

    @AfterEach
    void stop() {
        stopRouter();
        nodes.forEach(Server::shutdownNow);
        databases.forEach(TimeSeriesDB::close);
    }

    private WriteRequest batch(long time) {
        var request = WriteRequest.newBuilder();
        for (Labels labels : new MetricsGenerator(250, 4, time, 1, 42).series()) {
            request.addSeries(TimeSeries.newBuilder().addAllLabels(ProtoMapper.toProtoLabels(labels))
                    .addSamples(Sample.newBuilder().setTimestampMs(time).setValue(time)));
        }
        return request.build();
    }

    private QueryRequest query() {
        return QueryRequest.newBuilder().setEndMs(100)
                .addMatchers(Matcher.newBuilder().setName("__name__").setValue("cpu_usage")).build();
    }

    private StreamObserver<WriteRequest> openStream(CompletableFuture<WriteResponse> result) {
        return TimeSeriesServiceGrpc.newStub(channel).writeStream(new StreamObserver<>() {
            public void onNext(WriteResponse response) { result.complete(response); }
            public void onError(Throwable error) { result.completeExceptionally(error); }
            public void onCompleted() {}
        });
    }

    @Test
    void streamReportsFailureAfterFinishingHealthyShards() throws Exception {
        nodes.getFirst().shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        var result = new CompletableFuture<WriteResponse>();
        var stream = openStream(result);
        stream.onNext(batch(1));
        stream.onCompleted();
        var error = assertThrows(ExecutionException.class, () -> result.get(10, TimeUnit.SECONDS));
        assertEquals(Status.Code.UNAVAILABLE, Status.fromThrowable(error).getCode());
        assertTrue(databases.get(1).stats().headSamples() > 0);
        assertTrue(databases.get(2).stats().headSamples() > 0);
    }

    @Test
    void distributesWritesAndCombinesStreamResponses() throws Exception {
        assertEquals(1000, client.write(batch(1)).getAccepted());
        for (var db : databases) assertEquals(333, db.stats().numSeries(), 33);
        var result = new CompletableFuture<WriteResponse>();
        var stream = openStream(result);
        stream.onNext(batch(1));
        stream.onNext(batch(2));
        stream.onCompleted();
        var response = result.get(10, TimeUnit.SECONDS);
        assertEquals(1000, response.getAccepted());
        assertEquals(1000, response.getRejected());
        assertEquals(10, response.getErrorsCount());
        assertEquals(2000, client.getStats(Empty.getDefaultInstance()).getHeadSamples());
        var avg = client.query(query().toBuilder().setAggregation(Aggregation.AVG).addGroupBy("host").build());
        assertEquals(250, avg.getSeriesCount());
        for (var series : avg.getSeriesList()) assertEquals(1.5, series.getSamples(0).getValue(), 1e-9);
    }

    @Test
    void healthyShardsCommitWhenOneIsDown() throws Exception {
        nodes.getFirst().shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        var write = assertThrows(StatusRuntimeException.class, () -> client.write(batch(1)));
        assertEquals(Status.Code.UNAVAILABLE, write.getStatus().getCode());
        assertTrue(write.getMessage().contains("s0"));
        assertTrue(databases.get(1).stats().headSamples() > 0);
        assertTrue(databases.get(2).stats().headSamples() > 0);
        var read = assertThrows(StatusRuntimeException.class, () -> client.query(query()));
        assertEquals(Status.Code.UNAVAILABLE, read.getStatus().getCode());
    }

    @Test
    void newOwnerReceivesNewPointsAndQueryIncludesHistory() throws IOException {
        var expanded = new HashRing(List.of("s0", "s1", "s2", "s3"), 128);
        var moved = new MetricsGenerator(100, 4, 1, 1, 42).series().stream()
                .filter(labels -> expanded.lookup(labels).equals("s3")).findFirst().orElseThrow();
        router.append(moved, 1, 10);
        stopRouter();
        addShard();
        startRouter();
        router.append(moved, 2, 20);
        assertEquals(1, databases.getLast().stats().headSamples());
        var result = client.query(query());
        assertEquals(1, result.getSeriesCount());
        assertEquals(List.of(1L, 2L), result.getSeries(0).getSamplesList().stream()
                .map(Sample::getTimestampMs).toList());
    }

    @Test
    void directAppendPreservesOutOfOrderError() {
        Labels labels = Labels.of("cpu_usage", "host", "web-1");
        router.append(labels, 10, 1);
        var error = assertThrows(OutOfOrderSampleException.class, () -> router.append(labels, 5, 2));
        assertTrue(error.getMessage().contains("ts 5 <= last 10"));
    }

    @Test
    void maintenanceReachesAllShards() {
        client.write(batch(1));
        client.flush(Empty.getDefaultInstance());
        client.compact(Empty.getDefaultInstance());
        for (var db : databases) assertEquals(1, db.stats().numBlocks());
        client.deleteBefore(DeleteBeforeRequest.newBuilder().setTimestampMs(100).build());
        for (var db : databases) assertEquals(0, db.stats().numBlocks());
    }
}

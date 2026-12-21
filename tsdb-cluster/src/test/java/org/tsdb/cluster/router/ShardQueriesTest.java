package org.tsdb.cluster.router;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.tsdb.db.DbStats;
import org.tsdb.model.Aggregation;
import org.tsdb.model.Label;
import org.tsdb.model.Labels;
import org.tsdb.model.Matcher;
import org.tsdb.model.Query;
import org.tsdb.model.QueryResult;
import org.tsdb.model.Sample;
import org.tsdb.model.SeriesResult;
import org.tsdb.proto.Empty;
import org.tsdb.proto.LabelNamesRequest;
import org.tsdb.proto.LabelNamesResponse;
import org.tsdb.proto.LabelValuesRequest;
import org.tsdb.proto.LabelValuesResponse;
import org.tsdb.proto.QueryRequest;
import org.tsdb.proto.QueryResponse;
import org.tsdb.proto.Stats;
import org.tsdb.proto.TimeSeries;
import org.tsdb.proto.TimeSeriesServiceGrpc;

// Роутер против фейковых шардов: шард отдаёт свои серии как есть, чтобы проверять склейку и ошибки.
class ShardQueriesTest {
    private static final List<Matcher> CPU = List.of(new Matcher.Eq("__name__", "cpu_usage"));

    private final String prefix = InProcessServerBuilder.generateName();
    private final List<Server> servers = new ArrayList<>();
    private final List<ManagedChannel> channels = new ArrayList<>();
    private final Map<String, List<Channel>> shardNodes = new LinkedHashMap<>();
    private final ShardReads reads = new ShardReads() {
        @Override
        public List<String> shardIds() {
            return List.copyOf(shardNodes.keySet());
        }

        @Override
        public List<Channel> readChannels(String shardId) {
            return shardNodes.get(shardId);
        }
    };

    @AfterEach
    void shutdown() throws InterruptedException {
        channels.forEach(ManagedChannel::shutdownNow);
        servers.forEach(Server::shutdownNow);
        for (Server s : servers) {
            s.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void queryAggregatesOverRawSeriesOfAllShards() {
        FakeShard s0 = new FakeShard()
                .with(Labels.of("cpu_usage", "host", "a"), new Sample(100, 1))
                .with(Labels.of("cpu_usage", "host", "b"), new Sample(100, 1));
        FakeShard s1 = new FakeShard()
                .with(Labels.of("cpu_usage", "host", "c"), new Sample(100, 10));
        shard("s0", s0);
        shard("s1", s1);

        try (ShardQueries router = new ShardQueries(reads, 5_000, 1_000)) {
            Query avg = Query.range(CPU, 0, 200).aggregate(Aggregation.AVG, List.of(), 50);
            QueryResult res = router.query(avg);

            assertEquals(List.of(new SeriesResult(new Labels(List.of()), List.of(new Sample(100, 4.0)))),
                    res.series(), "(1 + 1 + 10) / 3, а не (1 + 10) / 2");
        }
        QueryRequest sent = s0.lastQuery;
        assertEquals(org.tsdb.proto.Aggregation.NONE, sent.getAggregation(), "шарду уходит сырой запрос");
        assertEquals(0, sent.getGroupByCount());
        assertEquals(0, sent.getStepMs());
        assertEquals(0, sent.getStartMs());
        assertEquals(200, sent.getEndMs());
        assertEquals("cpu_usage", sent.getMatchers(0).getValue());
    }

    @Test
    void rawQueryMergesSeriesSplitAcrossShards() {
        Labels web1 = Labels.of("cpu_usage", "host", "web-1");
        shard("s0", new FakeShard().with(web1, new Sample(10, 1), new Sample(20, 2)));
        shard("s1", new FakeShard().with(web1, new Sample(15, 1.5), new Sample(30, 3)));

        try (ShardQueries router = new ShardQueries(reads, 5_000, 1_000)) {
            QueryResult res = router.query(Query.range(CPU, 0, 100));
            assertEquals(List.of(new SeriesResult(web1, List.of(new Sample(10, 1), new Sample(15, 1.5),
                    new Sample(20, 2), new Sample(30, 3)))), res.series());
        }
    }

    @Test
    void labelsAreUnionedAndStatsSummed() {
        shard("s0", new FakeShard().with(Labels.of("cpu_usage", "host", "a", "dc", "eu"), new Sample(1, 1))
                .stats(2, 1, 10, 100));
        shard("s1", new FakeShard().with(Labels.of("mem_usage", "host", "b"), new Sample(1, 1))
                .with(Labels.of("cpu_usage", "host", "a"), new Sample(1, 1))
                .stats(3, 0, 5, 50));

        try (ShardQueries router = new ShardQueries(reads, 5_000, 1_000)) {
            assertEquals(List.of("__name__", "dc", "host"), List.copyOf(router.labelNames()));
            assertEquals(List.of("a", "b"), List.copyOf(router.labelValues("host")));
            assertEquals(List.of("cpu_usage", "mem_usage"), List.copyOf(router.labelValues("__name__")));
            assertEquals(new DbStats(5, 1, 15, 150), router.stats());
        }
    }

    // Лидер шарда упал (идут выборы из лабы 4) — чтение уходит на реплику того же шарда.
    @Test
    void readFallsBackToNextNodeOfShard() {
        Labels a = Labels.of("cpu_usage", "host", "a");
        FakeShard deadLeader = new FakeShard().failing(Status.UNAVAILABLE);
        FakeShard replica = new FakeShard().with(a, new Sample(10, 1));
        shard("s0", deadLeader, replica);

        try (ShardQueries router = new ShardQueries(reads, 5_000, 1_000)) {
            assertEquals(List.of(new Sample(10, 1)), router.query(Query.range(CPU, 0, 100)).series().get(0).samples());
        }
        assertEquals(1, deadLeader.calls.get());
        assertEquals(1, replica.calls.get());
    }

    @Test
    void wholeShardDownIsUnavailableNotPartialAnswer() {
        shard("s0", new FakeShard().with(Labels.of("cpu_usage", "host", "a"), new Sample(10, 1)));
        shard("s1", new FakeShard().failing(Status.UNAVAILABLE), new FakeShard().failing(Status.UNAVAILABLE));

        try (ShardQueries router = new ShardQueries(reads, 5_000, 1_000)) {
            StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
                    () -> router.query(Query.range(CPU, 0, 100)));
            assertEquals(Status.Code.UNAVAILABLE, e.getStatus().getCode());
            assertTrue(e.getStatus().getDescription().contains("s1"), e.getStatus().getDescription());

            assertEquals(Status.Code.UNAVAILABLE,
                    assertThrows(StatusRuntimeException.class, router::labelNames).getStatus().getCode());
        }
    }

    @Test
    void shardErrorOtherThanUnavailableIsReturnedAsIs() {
        FakeShard bad = new FakeShard().failing(Status.INVALID_ARGUMENT.withDescription("bad regex"));
        FakeShard replica = new FakeShard();
        shard("s0", bad, replica);

        try (ShardQueries router = new ShardQueries(reads, 5_000, 1_000)) {
            StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
                    () -> router.query(Query.range(CPU, 0, 100)));
            assertEquals(Status.Code.INVALID_ARGUMENT, e.getStatus().getCode());
            assertEquals("bad regex", e.getStatus().getDescription());
        }
        assertEquals(0, replica.calls.get(), "ошибку запроса на реплике не повторяем");
    }

    @Test
    void tooManyPointsIsResourceExhausted() {
        Labels a = Labels.of("cpu_usage", "host", "a");
        Labels b = Labels.of("cpu_usage", "host", "b");
        shard("s0", new FakeShard().with(a, new Sample(1, 1), new Sample(2, 1), new Sample(3, 1)));
        shard("s1", new FakeShard().with(b, new Sample(1, 1), new Sample(2, 1), new Sample(3, 1)));

        try (ShardQueries router = new ShardQueries(reads, 5_000, 5)) {
            StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
                    () -> router.query(Query.range(CPU, 0, 100)));
            assertEquals(Status.Code.RESOURCE_EXHAUSTED, e.getStatus().getCode());
        }
        try (ShardQueries router = new ShardQueries(reads, 5_000, 6)) {
            assertEquals(2, router.query(Query.range(CPU, 0, 100)).series().size(), "ровно на пределе — можно");
        }
    }

    @Test
    void slowShardHitsSharedDeadline() throws InterruptedException {
        CountDownLatch release = new CountDownLatch(1);
        shard("s0", new FakeShard());
        shard("s1", new FakeShard().blockingOn(release), new FakeShard().blockingOn(release));

        try (ShardQueries router = new ShardQueries(reads, 200, 1_000)) {
            long started = System.nanoTime();
            StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
                    () -> router.query(Query.range(CPU, 0, 100)));
            long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertEquals(Status.Code.UNAVAILABLE, e.getStatus().getCode());
            assertTrue(tookMs < 2_000, "один дедлайн на вызов, а не на каждую попытку: " + tookMs + " ms");
        } finally {
            release.countDown();
        }
    }

    @Test
    void malformedShardAnswerIsInternal() {
        shard("s0", new FakeShard().with(Labels.of("cpu_usage"), new Sample(20, 1), new Sample(10, 2)));
        try (ShardQueries router = new ShardQueries(reads, 5_000, 1_000)) {
            assertEquals(Status.Code.INTERNAL, assertThrows(StatusRuntimeException.class,
                    () -> router.query(Query.range(CPU, 0, 100))).getStatus().getCode());
        }
    }

    @Test
    void noShardsMeansEmptyAnswer() {
        try (ShardQueries router = new ShardQueries(reads, 5_000, 1_000)) {
            assertEquals(List.of(), router.query(Query.range(CPU, 0, 100)).series());
            assertEquals(new DbStats(0, 0, 0, 0), router.stats());
        }
    }

    private void shard(String id, FakeShard... nodes) {
        List<Channel> list = new ArrayList<>();
        for (int i = 0; i < nodes.length; i++) {
            String name = prefix + "-" + id + "-" + i;
            try {
                servers.add(InProcessServerBuilder.forName(name)
                        .addService(nodes[i]).build().start());
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
            ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
            channels.add(channel);
            list.add(channel);
        }
        shardNodes.put(id, List.copyOf(list));
    }

    private static final class FakeShard extends TimeSeriesServiceGrpc.TimeSeriesServiceImplBase {
        private final List<SeriesResult> series = new ArrayList<>();
        private final AtomicInteger calls = new AtomicInteger();
        private Stats stats = Stats.getDefaultInstance();
        private Status failure;
        private CountDownLatch blockUntil;
        private volatile QueryRequest lastQuery;

        FakeShard with(Labels labels, Sample... samples) {
            series.add(new SeriesResult(labels, List.of(samples)));
            return this;
        }

        FakeShard stats(long numSeries, long blocks, long headSamples, long diskBytes) {
            stats = Stats.newBuilder().setSeries(numSeries).setBlocks(blocks)
                    .setHeadSamples(headSamples).setDiskBytes(diskBytes).build();
            return this;
        }

        FakeShard failing(Status status) {
            failure = status;
            return this;
        }

        FakeShard blockingOn(CountDownLatch latch) {
            blockUntil = latch;
            return this;
        }

        private boolean fail(StreamObserver<?> response) {
            calls.incrementAndGet();
            if (blockUntil != null) {
                try {
                    blockUntil.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (failure != null) {
                response.onError(failure.asRuntimeException());
                return true;
            }
            return false;
        }

        @Override
        public void query(QueryRequest request, StreamObserver<QueryResponse> response) {
            lastQuery = request;
            if (fail(response)) {
                return;
            }
            QueryResponse.Builder b = QueryResponse.newBuilder();
            for (SeriesResult s : series) {
                TimeSeries.Builder ts = TimeSeries.newBuilder();
                for (Label l : s.labels().labels()) {
                    ts.addLabels(org.tsdb.proto.Label.newBuilder().setName(l.name()).setValue(l.value()));
                }
                for (Sample p : s.samples()) {
                    ts.addSamples(org.tsdb.proto.Sample.newBuilder().setTimestampMs(p.timestamp()).setValue(p.value()));
                }
                b.addSeries(ts);
            }
            response.onNext(b.build());
            response.onCompleted();
        }

        @Override
        public void labelNames(LabelNamesRequest request, StreamObserver<LabelNamesResponse> response) {
            if (fail(response)) {
                return;
            }
            response.onNext(LabelNamesResponse.newBuilder().addAllNames(series.stream()
                    .flatMap(s -> s.labels().labels().stream()).map(Label::name).distinct().toList()).build());
            response.onCompleted();
        }

        @Override
        public void labelValues(LabelValuesRequest request, StreamObserver<LabelValuesResponse> response) {
            if (fail(response)) {
                return;
            }
            response.onNext(LabelValuesResponse.newBuilder().addAllValues(series.stream()
                    .flatMap(s -> s.labels().get(request.getName()).stream()).distinct().toList()).build());
            response.onCompleted();
        }

        @Override
        public void getStats(Empty request, StreamObserver<Stats> response) {
            if (fail(response)) {
                return;
            }
            response.onNext(stats);
            response.onCompleted();
        }
    }
}

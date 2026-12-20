package org.tsdb.server;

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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.tsdb.cluster.router.ShardQueries;
import org.tsdb.cluster.router.ShardReads;
import org.tsdb.db.DbOptions;
import org.tsdb.db.LocalTimeSeriesDB;
import org.tsdb.db.SampleInput;
import org.tsdb.db.TimeSeriesDB;
import org.tsdb.model.Aggregation;
import org.tsdb.model.Labels;
import org.tsdb.model.Matcher;
import org.tsdb.model.Query;
import org.tsdb.model.QueryResult;
import org.tsdb.model.Sample;
import org.tsdb.model.SeriesResult;

// Роутер = одиночная БД (lab5-sharding-java.md, раздел 7): одни и те же данные пишем в одиночную БД
// и раскладываем по трём настоящим узлам; запросы через ShardQueries должны дать тот же ответ.
// Пока нет HashRing (роль A), серию на шард кладёт простой hash % 3 — для чтения это неважно.
class RouterQueryIntegrationTest {
    private static final List<String> SHARDS = List.of("s0", "s1", "s2");
    private static final long START = 1_700_000_000_000L;
    private static final long STEP = 15_000;
    private static final int POINTS = 40;
    private static final List<Matcher> CPU = List.of(new Matcher.Eq("__name__", "cpu_usage"));

    @TempDir Path dir;
    private final String prefix = InProcessServerBuilder.generateName();
    private final Map<String, LocalTimeSeriesDB> shardDbs = new LinkedHashMap<>();
    private final Map<String, Server> servers = new LinkedHashMap<>();
    private final Map<String, List<Channel>> nodes = new LinkedHashMap<>();
    private final List<ManagedChannel> channels = new ArrayList<>();
    private TimeSeriesDB single;
    private ShardQueries router;

    private final ShardReads reads = new ShardReads() {
        @Override
        public List<String> shardIds() {
            return List.copyOf(nodes.keySet());
        }

        @Override
        public List<Channel> readChannels(String shardId) {
            return nodes.get(shardId);
        }
    };

    @BeforeEach
    void start() throws Exception {
        single = LocalTimeSeriesDB.open(options("single"));
        for (String id : SHARDS) {
            LocalTimeSeriesDB db = LocalTimeSeriesDB.open(options(id));
            shardDbs.put(id, db);
            String name = prefix + "-" + id;
            servers.put(id, InProcessServerBuilder.forName(name)
                    .addService(new TimeSeriesServiceImpl(db)).build().start());
            ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
            channels.add(channel);
            nodes.put(id, List.of(channel));
        }
        router = new ShardQueries(reads, 5_000, 1_000_000);
    }

    @AfterEach
    void stop() throws Exception {
        router.close();
        channels.forEach(ManagedChannel::shutdownNow);
        for (Server s : servers.values()) {
            s.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
        shardDbs.values().forEach(TimeSeriesDB::close);
        single.close();
    }

    private DbOptions options(String name) {
        return DbOptions.builder(dir.resolve(name)).walSyncIntervalMs(0).compactionIntervalMs(0).build();
    }

    @Test
    void aggregatesThroughRouterMatchSingleDb() {
        loadSameData();

        // все серии разъехались по шардам — иначе тест ничего не проверяет
        for (LocalTimeSeriesDB db : shardDbs.values()) {
            assertTrue(db.stats().numSeries() > 0);
        }
        assertEquals(single.stats().numSeries(), router.stats().numSeries());

        long end = START + POINTS * STEP;
        Query base = Query.range(List.of(CPU.get(0), new Matcher.Regex("service", "api|web")), START, end);
        List<Query> queries = List.of(
                base,
                base.aggregate(Aggregation.AVG, List.of("host"), 0),
                base.aggregate(Aggregation.AVG, List.of("host"), 60_000),
                base.aggregate(Aggregation.SUM, List.of("service"), 60_000),
                base.aggregate(Aggregation.MIN, List.of(), 0),
                base.aggregate(Aggregation.MAX, List.of("host", "service"), 120_000),
                base.aggregate(Aggregation.COUNT, List.of("dc"), 60_000));
        for (Query q : queries) {
            assertSameResult(single.query(q), router.query(q), q.aggregation() + " by " + q.groupBy());
        }

        assertEquals(single.labelNames(), router.labelNames());
        assertEquals(single.labelValues("host"), router.labelValues("host"));
        assertEquals(single.labelValues("__name__"), router.labelValues("__name__"));
    }

    // Добавили шард без переноса истории (раздел 5): старые точки серии на одном шарде, новые — на другом.
    @Test
    void seriesMovedToAnotherShardIsReadWholeAndInOrder() {
        Labels web1 = Labels.of("cpu_usage", "host", "web-1", "service", "api");
        List<SampleInput> old = new ArrayList<>();
        List<SampleInput> fresh = new ArrayList<>();
        for (int i = 0; i < POINTS; i++) {
            SampleInput s = new SampleInput(web1, START + i * STEP, i);
            single.append(web1, s.timestamp(), s.value());
            (i < POINTS / 2 ? old : fresh).add(s);
        }
        shardDbs.get("s0").appendBatch(old);
        shardDbs.get("s2").appendBatch(fresh);

        Query raw = Query.range(CPU, START, START + POINTS * STEP);
        assertEquals(single.query(raw), router.query(raw));
        Query avg = raw.aggregate(Aggregation.AVG, List.of("host"), 0);
        assertSameResult(single.query(avg), router.query(avg), "avg by host");
    }

    @Test
    void shardDownMakesQueryUnavailable() throws Exception {
        loadSameData();
        servers.get("s1").shutdownNow().awaitTermination(5, TimeUnit.SECONDS);

        StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
                () -> router.query(Query.range(CPU, START, START + POINTS * STEP)));
        assertEquals(Status.Code.UNAVAILABLE, e.getStatus().getCode());
        assertTrue(e.getStatus().getDescription().contains("s1"), e.getStatus().getDescription());
    }

    // 3 сервиса × 10 хостов × 4 ядра × 2 dc, разные метрики; одни и те же точки — в одиночную БД и в шард.
    private void loadSameData() {
        Random random = new Random(42);
        Map<String, List<SampleInput>> byShard = new LinkedHashMap<>();
        List<SampleInput> all = new ArrayList<>();
        for (String metric : List.of("cpu_usage", "mem_usage")) {
            for (String service : List.of("api", "web", "db")) {
                for (int host = 0; host < 10; host++) {
                    for (int core = 0; core < 4; core++) {
                        Labels labels = Labels.of(metric, "service", service, "host", "host-" + host,
                                "core", String.valueOf(core), "dc", host % 2 == 0 ? "eu" : "us");
                        String shard = SHARDS.get(Math.floorMod(labels.canonical().hashCode(), SHARDS.size()));
                        for (int i = 0; i < POINTS; i++) {
                            SampleInput s = new SampleInput(labels, START + i * STEP, random.nextDouble() * 100);
                            all.add(s);
                            byShard.computeIfAbsent(shard, k -> new ArrayList<>()).add(s);
                        }
                    }
                }
            }
        }
        single.appendBatch(all);
        byShard.forEach((shard, batch) -> shardDbs.get(shard).appendBatch(batch));
    }

    // Порядок сложения double в роутере другой — побитового равенства не ждём, относительная точность 1e-9.
    private static void assertSameResult(QueryResult expected, QueryResult actual, String what) {
        assertEquals(expected.series().size(), actual.series().size(), what + ": number of series");
        for (int i = 0; i < expected.series().size(); i++) {
            SeriesResult e = expected.series().get(i);
            SeriesResult a = actual.series().get(i);
            assertEquals(e.labels(), a.labels(), what);
            assertEquals(e.samples().size(), a.samples().size(), what + " " + e.labels().canonical());
            for (int j = 0; j < e.samples().size(); j++) {
                Sample es = e.samples().get(j);
                Sample as = a.samples().get(j);
                assertEquals(es.timestamp(), as.timestamp(), what);
                assertEquals(es.value(), as.value(), 1e-9 * Math.max(1, Math.abs(es.value())),
                        what + " " + e.labels().canonical() + " @" + es.timestamp());
            }
        }
    }
}

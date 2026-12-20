package org.tsdb.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.tsdb.testing.Fixtures.samplesOf;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.tsdb.encoding.ListChunk;
import org.tsdb.index.PostingsIterator;
import org.tsdb.model.Aggregation;
import org.tsdb.model.Labels;
import org.tsdb.model.Matcher;
import org.tsdb.model.Query;
import org.tsdb.model.QueryResult;
import org.tsdb.model.Sample;
import org.tsdb.model.SeriesResult;

// Ответы шардов как источники движка: так роутер агрегирует поверх них в лабе 5.
class RemoteQueryableTest {
    private static final QueryEngine ENGINE = new DefaultQueryEngine();
    private static final List<Matcher> CPU = List.of(new Matcher.Eq("__name__", "cpu_usage"));

    private static RemoteQueryable shard(SeriesResult... series) {
        return RemoteQueryable.of(new QueryResult(List.of(series)));
    }

    private static SeriesResult series(Labels labels, Sample... samples) {
        return new SeriesResult(labels, List.of(samples));
    }

    @Test
    void exposesSeriesByPositionAndTimeBounds() {
        Labels a = Labels.of("cpu_usage", "host", "a");
        Labels b = Labels.of("cpu_usage", "host", "b");
        RemoteQueryable remote = shard(
                series(a, new Sample(10, 1), new Sample(20, 2)),
                series(Labels.of("cpu_usage", "host", "empty")),
                series(b, new Sample(5, 3)));

        assertEquals(2, remote.numSeries(), "серия без точек отброшена");
        assertEquals(3, remote.numSamples());
        assertEquals(5, remote.minTime());
        assertEquals(20, remote.maxTime());

        PostingsIterator it = remote.select(CPU).iterator();
        assertTrue(it.next());
        assertEquals(0, it.at());
        assertTrue(it.next());
        assertEquals(1, it.at());
        assertEquals(false, it.next());

        assertEquals(Optional.of(a), remote.labels(0));
        assertEquals(Optional.of(b), remote.labels(1));
        assertEquals(Optional.empty(), remote.labels(2));
        assertEquals(List.of(new Sample(10, 1), new Sample(20, 2)),
                ListChunk.samplesOf(remote.chunks(0, 0, 100).get(0)));
        assertEquals(List.of(), remote.chunks(0, 21, 100), "chunk вне диапазона не отдаём");
        assertEquals(List.of(), remote.chunks(7, 0, 100));
    }

    @Test
    void emptyAnswerIsSkippedByEngine() {
        RemoteQueryable empty = shard();
        assertTrue(empty.minTime() > empty.maxTime());
        assertEquals(List.of(), ENGINE.execute(Query.range(CPU, 0, 100), List.of(empty)).series());
    }

    @Test
    void rejectsUnorderedSamples() {
        assertThrows(IllegalArgumentException.class,
                () -> shard(series(Labels.of("cpu_usage"), new Sample(20, 1), new Sample(10, 2))));
    }

    // Пример из lab5-sharding-java.md, раздел 4: avg считается по всем точкам, а не как avg от avg шардов.
    @Test
    void avgAcrossShardsIsNotAvgOfAvg() {
        RemoteQueryable s0 = shard(
                series(Labels.of("cpu_usage", "host", "a"), new Sample(100, 1)),
                series(Labels.of("cpu_usage", "host", "b"), new Sample(100, 1)));
        RemoteQueryable s1 = shard(
                series(Labels.of("cpu_usage", "host", "c"), new Sample(100, 10)));

        QueryResult res = ENGINE.execute(
                Query.range(CPU, 0, 200).aggregate(Aggregation.AVG, List.of(), 0), List.of(s0, s1));

        assertEquals(List.of(new Sample(200, 4.0)), samplesOf(res, new Labels(List.of())));
    }

    @Test
    void avgByHostAcrossShards() {
        RemoteQueryable s0 = shard(
                series(Labels.of("cpu_usage", "host", "a", "core", "0"), new Sample(110, 1), new Sample(160, 3)),
                series(Labels.of("cpu_usage", "host", "b", "core", "0"), new Sample(130, 10)));
        RemoteQueryable s1 = shard(
                series(Labels.of("cpu_usage", "host", "a", "core", "1"), new Sample(120, 2), new Sample(170, 5)),
                series(Labels.of("cpu_usage", "host", "b", "core", "1"), new Sample(180, 20)));

        QueryResult res = ENGINE.execute(
                Query.range(CPU, 100, 200).aggregate(Aggregation.AVG, List.of("host"), 50), List.of(s0, s1));

        Labels hostA = new Labels(List.of(new org.tsdb.model.Label("host", "a")));
        Labels hostB = new Labels(List.of(new org.tsdb.model.Label("host", "b")));
        assertEquals(List.of(new Sample(100, 1.5), new Sample(150, 4.0)), samplesOf(res, hostA));
        assertEquals(List.of(new Sample(100, 10.0), new Sample(150, 20.0)), samplesOf(res, hostB));
    }

    // Ребалансировка без переноса (раздел 5): новые точки серии ушли на новый шард, старые остались
    // на старом, диапазоны могут пересекаться. Серия читается целиком, по порядку, без дублей.
    @Test
    void seriesSplitAcrossShardsIsMergedInOrder() {
        Labels web1 = Labels.of("cpu_usage", "host", "web-1");
        RemoteQueryable newShard = shard(series(web1, new Sample(25, 2.5), new Sample(30, 3), new Sample(40, 4)));
        RemoteQueryable oldShard = shard(series(web1, new Sample(10, 1), new Sample(20, 2), new Sample(30, 3)));

        // новый шард первым: порядок источников в роутере — порядок shardIds, а не времени
        QueryResult raw = ENGINE.execute(Query.range(CPU, 0, 100), List.of(newShard, oldShard));
        assertEquals(List.of(new Sample(10, 1), new Sample(20, 2), new Sample(25, 2.5),
                new Sample(30, 3), new Sample(40, 4)), samplesOf(raw, web1));

        QueryResult count = ENGINE.execute(
                Query.range(CPU, 0, 100).aggregate(Aggregation.COUNT, List.of(), 0), List.of(newShard, oldShard));
        assertEquals(List.of(new Sample(100, 5)), samplesOf(count, new Labels(List.of())),
                "точка ts=30 на обоих шардах посчитана один раз");
    }
}

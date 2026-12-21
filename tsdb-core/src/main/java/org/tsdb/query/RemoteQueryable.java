package org.tsdb.query;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import org.tsdb.encoding.Chunk;
import org.tsdb.encoding.ListChunk;
import org.tsdb.index.Postings;
import org.tsdb.model.Labels;
import org.tsdb.model.Matcher;
import org.tsdb.model.QueryResult;
import org.tsdb.model.Sample;
import org.tsdb.model.SeriesResult;

/**
 * Ответ одного шарда на сырой запрос ({@code Query.range}), обёрнутый в {@link Queryable}.
 * Роутер отдаёт такие источники тому же {@link DefaultQueryEngine}, что работает на одиночном узле,
 * и агрегирует уже над ними: avg от avg шардов — не avg.
 *
 * <p>id серии — её номер в ответе, {@code 0..n-1}. Шард уже отфильтровал серии по matchers запроса,
 * поэтому {@link #select} отдаёт все id и matchers не перепроверяет: источник годится только для того
 * запроса, на который шард отвечал. Точки серии — один {@link ListChunk}; серии без точек отброшены.
 * Неизменяем, потокобезопасен.
 */
public final class RemoteQueryable implements Queryable {
    private final List<SeriesResult> series;
    private final long minTime;
    private final long maxTime;

    private RemoteQueryable(List<SeriesResult> series) {
        this.series = series;
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        for (SeriesResult s : series) {
            min = Math.min(min, s.samples().get(0).timestamp());
            max = Math.max(max, s.samples().get(s.samples().size() - 1).timestamp());
        }
        this.minTime = min;
        this.maxTime = max;
    }

    /**
     * @param result сырые серии шарда: полные лейблы, точки по возрастанию ts
     * @throws IllegalArgumentException если точки серии не строго возрастают — так шард отвечать не должен
     */
    public static RemoteQueryable of(QueryResult result) {
        Objects.requireNonNull(result, "result");
        List<SeriesResult> nonEmpty = new ArrayList<>(result.series().size());
        for (SeriesResult s : result.series()) {
            if (s.samples().isEmpty()) {
                continue;
            }
            requireIncreasing(s);
            nonEmpty.add(s);
        }
        return new RemoteQueryable(List.copyOf(nonEmpty));
    }

    private static void requireIncreasing(SeriesResult s) {
        List<Sample> samples = s.samples();
        for (int i = 1; i < samples.size(); i++) {
            if (samples.get(i).timestamp() <= samples.get(i - 1).timestamp()) {
                throw new IllegalArgumentException("samples of " + s.labels().canonical()
                        + " are not strictly increasing at index " + i);
            }
        }
    }

    public int numSeries() {
        return series.size();
    }

    public long numSamples() {
        long n = 0;
        for (SeriesResult s : series) {
            n += s.samples().size();
        }
        return n;
    }

    // Пустой источник: minTime > maxTime, движок его пропустит.
    @Override
    public long minTime() {
        return minTime;
    }

    @Override
    public long maxTime() {
        return maxTime;
    }

    @Override
    public Postings select(List<Matcher> matchers) {
        long[] ids = new long[series.size()];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = i;
        }
        return Postings.of(ids);
    }

    @Override
    public Optional<Labels> labels(long id) {
        return inRange(id) ? Optional.of(series.get((int) id).labels()) : Optional.empty();
    }

    @Override
    public List<Chunk> chunks(long id, long start, long end) {
        if (!inRange(id)) {
            return List.of();
        }
        List<Sample> samples = series.get((int) id).samples();
        if (samples.get(samples.size() - 1).timestamp() < start || samples.get(0).timestamp() > end) {
            return List.of();
        }
        return List.of(new ListChunk(samples));
    }

    private boolean inRange(long id) {
        return id >= 0 && id < series.size();
    }
}

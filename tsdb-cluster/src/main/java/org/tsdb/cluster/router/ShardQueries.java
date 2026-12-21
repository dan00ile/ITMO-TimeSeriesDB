package org.tsdb.cluster.router;

import io.grpc.Channel;
import io.grpc.Deadline;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import org.tsdb.db.DbStats;
import org.tsdb.model.Query;
import org.tsdb.model.QueryResult;
import org.tsdb.proto.Empty;
import org.tsdb.proto.LabelNamesRequest;
import org.tsdb.proto.LabelValuesRequest;
import org.tsdb.proto.QueryRequest;
import org.tsdb.proto.Stats;
import org.tsdb.proto.TimeSeriesServiceGrpc;
import org.tsdb.proto.TimeSeriesServiceGrpc.TimeSeriesServiceBlockingStub;
import org.tsdb.query.DefaultQueryEngine;
import org.tsdb.query.QueryEngine;
import org.tsdb.query.Queryable;
import org.tsdb.query.RemoteQueryable;

/**
 * Чтение через роутер (scatter–gather): {@code query}, {@code labelNames}, {@code labelValues},
 * {@code stats} из {@code TimeSeriesDB}. {@code ShardRouter} делегирует их сюда.
 *
 * <p>Запрос уходит на все шарды параллельно как сырой {@code Query.range(matchers, start, end)}.
 * Ответ каждого шарда оборачивается в {@link RemoteQueryable}, и агрегирует тот же
 * {@link DefaultQueryEngine}, что на одиночном узле. Поэтому {@code avg} считается по всем точкам,
 * а не как avg от avg шардов. Серия, оказавшаяся на двух шардах после добавления шарда, склеивается
 * движком по {@code Labels}, а её точки сортируются по времени.
 *
 * <p>Ошибки (как {@link StatusRuntimeException}, их пропускает {@code GrpcErrors} сервера):
 * <ul>
 *   <li>узел шарда {@code UNAVAILABLE} — пробуем следующий узел того же шарда (реплику). Так чтение
 *       переживает падение лидера и время выборов из лабы 4;</li>
 *   <li>все узлы шарда недоступны или истёк дедлайн — {@code UNAVAILABLE} с именем шарда. Частичный
 *       ответ агрегата был бы враньём;</li>
 *   <li>в ответах шардов больше {@code maxPoints} точек — {@code RESOURCE_EXHAUSTED};</li>
 *   <li>прочие ошибки шарда (например, {@code INVALID_ARGUMENT} на плохой regex) отдаются клиенту как есть.</li>
 * </ul>
 *
 * <p>Один дедлайн {@code timeoutMs} на весь вызов: все шарды и все попытки укладываются в него.
 * Потокобезопасен.
 */
public final class ShardQueries implements AutoCloseable {
    private final ShardReads shards;
    private final long timeoutMs;
    private final long maxPoints;
    private final QueryEngine engine = new DefaultQueryEngine();
    private final ExecutorService fanOut = Executors.newVirtualThreadPerTaskExecutor();

    /**
     * @param timeoutMs дедлайн одного вызова на все шарды, &gt; 0
     * @param maxPoints предел сырых точек, которые роутер готов собрать в память на один запрос, &gt; 0
     */
    public ShardQueries(ShardReads shards, long timeoutMs, long maxPoints) {
        this.shards = Objects.requireNonNull(shards, "shards");
        if (timeoutMs <= 0) {
            throw new IllegalArgumentException("timeoutMs must be > 0, got " + timeoutMs);
        }
        if (maxPoints <= 0) {
            throw new IllegalArgumentException("maxPoints must be > 0, got " + maxPoints);
        }
        this.timeoutMs = timeoutMs;
        this.maxPoints = maxPoints;
    }

    public QueryResult query(Query query) {
        Objects.requireNonNull(query, "query");
        QueryRequest raw = RouterProtoMapper.rawRequest(query);
        AtomicLong points = new AtomicLong();
        Map<String, RemoteQueryable> answers = scatter((shard, stub) -> {
            RemoteQueryable remote = remote(shard, stub.query(raw));
            if (points.addAndGet(remote.numSamples()) > maxPoints) {
                throw Status.RESOURCE_EXHAUSTED
                        .withDescription("query selects more than " + maxPoints + " points; narrow the time range or matchers")
                        .asRuntimeException();
            }
            return remote;
        });
        List<Queryable> sources = new ArrayList<>(answers.values());
        return engine.execute(query, sources);
    }

    public Set<String> labelNames() {
        SortedSet<String> names = new TreeSet<>();
        scatter((shard, stub) -> stub.labelNames(LabelNamesRequest.getDefaultInstance()).getNamesList())
                .values().forEach(names::addAll);
        return Collections.unmodifiableSortedSet(names);
    }

    public Set<String> labelValues(String name) {
        Objects.requireNonNull(name, "name");
        LabelValuesRequest request = LabelValuesRequest.newBuilder().setName(name).build();
        SortedSet<String> values = new TreeSet<>();
        scatter((shard, stub) -> stub.labelValues(request).getValuesList())
                .values().forEach(values::addAll);
        return Collections.unmodifiableSortedSet(values);
    }

    // Сумма по шардам. Серия, которая после добавления шарда живёт на двух, считается дважды.
    public DbStats stats() {
        long series = 0;
        long blocks = 0;
        long headSamples = 0;
        long diskBytes = 0;
        for (Stats s : scatter((shard, stub) -> stub.getStats(Empty.getDefaultInstance())).values()) {
            series += s.getSeries();
            blocks += s.getBlocks();
            headSamples += s.getHeadSamples();
            diskBytes += s.getDiskBytes();
        }
        return new DbStats(series, blocks, headSamples, diskBytes);
    }

    @Override
    public void close() {
        fanOut.shutdownNow();
    }

    private static RemoteQueryable remote(String shard, org.tsdb.proto.QueryResponse response) {
        try {
            return RemoteQueryable.of(RouterProtoMapper.toModel(response));
        } catch (IllegalArgumentException e) {
            // не INVALID_ARGUMENT: клиент тут ни при чём, сломан ответ шарда
            throw Status.INTERNAL.withDescription("shard " + shard + " returned a malformed response: "
                    + e.getMessage()).withCause(e).asRuntimeException();
        }
    }

    @FunctionalInterface
    private interface ShardCall<T> {
        T call(String shard, TimeSeriesServiceBlockingStub stub);
    }

    // Вызов на каждом шарде параллельно; ответы в порядке shardIds. Любая ошибка — ошибка всего вызова.
    private <T> Map<String, T> scatter(ShardCall<T> call) {
        List<String> ids = List.copyOf(shards.shardIds());
        Deadline deadline = Deadline.after(timeoutMs, TimeUnit.MILLISECONDS);
        List<Callable<T>> tasks = ids.stream()
                .<Callable<T>>map(id -> () -> callShard(id, deadline, stub -> call.call(id, stub)))
                .toList();
        List<Future<T>> futures;
        try {
            futures = fanOut.invokeAll(tasks);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Status.CANCELLED.withDescription("interrupted while waiting for shards").asRuntimeException();
        }
        Map<String, T> results = new LinkedHashMap<>();
        RuntimeException failure = null;
        for (int i = 0; i < ids.size(); i++) {
            try {
                results.put(ids.get(i), futures.get(i).get());
            } catch (ExecutionException e) {
                RuntimeException error = e.getCause() instanceof RuntimeException r
                        ? r
                        : Status.INTERNAL.withCause(e.getCause()).asRuntimeException();
                failure = moreSevere(failure, error);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw Status.CANCELLED.withDescription("interrupted while waiting for shards").asRuntimeException();
            }
        }
        if (failure != null) {
            throw failure;
        }
        return results;
    }

    // Из ошибок нескольких шардов показываем ту, что объясняет больше: ошибку запроса клиента
    // (INVALID_ARGUMENT, RESOURCE_EXHAUSTED) — раньше, чем недоступность шарда.
    private static RuntimeException moreSevere(RuntimeException current, RuntimeException next) {
        if (current == null) {
            return next;
        }
        return isUnavailable(current) && !isUnavailable(next) ? next : current;
    }

    private static boolean isUnavailable(RuntimeException e) {
        return e instanceof StatusRuntimeException s && s.getStatus().getCode() == Status.Code.UNAVAILABLE;
    }

    // Узлы шарда по очереди, пока один не ответит. Недоступный узел и истёкший дедлайн — повод идти
    // дальше (или сдаться, если дедлайн истёк); остальные ошибки — ответ шарда, отдаём как есть.
    private <T> T callShard(String shard, Deadline deadline,
                            Function<TimeSeriesServiceBlockingStub, T> call) {
        List<Channel> nodes = shards.readChannels(shard);
        if (nodes.isEmpty()) {
            throw unavailable(shard, "no nodes configured", null);
        }
        StatusRuntimeException last = null;
        for (Channel node : nodes) {
            if (deadline.isExpired()) {
                break;
            }
            try {
                return call.apply(TimeSeriesServiceGrpc.newBlockingStub(node).withDeadline(deadline));
            } catch (StatusRuntimeException e) {
                Status.Code code = e.getStatus().getCode();
                if (code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED) {
                    throw e;
                }
                last = e;
            }
        }
        String reason = last != null ? last.getStatus().getCode() + ": " + last.getStatus().getDescription()
                : "deadline of " + timeoutMs + " ms exceeded";
        throw unavailable(shard, reason, last);
    }

    private static StatusRuntimeException unavailable(String shard, String reason, Throwable cause) {
        return Status.UNAVAILABLE.withDescription("shard " + shard + " unavailable: " + reason)
                .withCause(cause).asRuntimeException();
    }
}

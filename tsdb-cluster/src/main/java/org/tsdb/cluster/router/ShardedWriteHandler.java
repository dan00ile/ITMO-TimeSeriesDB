package org.tsdb.cluster.router;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.tsdb.model.Labels;
import org.tsdb.proto.Empty;
import org.tsdb.proto.TimeSeries;
import org.tsdb.proto.TimeSeriesServiceGrpc.TimeSeriesServiceBlockingStub;
import org.tsdb.proto.WriteRequest;
import org.tsdb.proto.WriteResponse;

public final class ShardedWriteHandler implements WriteHandler {
    private final HashRing ring;
    private final ShardTable shards;
    private final long timeoutMs;

    public ShardedWriteHandler(RouterConfig config, ShardTable shards) {
        this.ring = new HashRing(config.shardIds(), config.ring().virtualNodes());
        this.shards = shards;
        this.timeoutMs = config.queryTimeoutMs();
    }

    private Map<String, WriteRequest.Builder> split(WriteRequest request) {
        Map<String, WriteRequest.Builder> batches = new LinkedHashMap<>();
        for (TimeSeries series : request.getSeriesList()) {
            Labels labels = RouterProtoMapper.labels(series.getLabelsList());
            if (labels.metric().orElse("").isBlank()) {
                throw new IllegalArgumentException("Missing metric name (__name__)");
            }
            String id = ring.lookup(labels);
            batches.computeIfAbsent(id, key -> WriteRequest.newBuilder()).addSeries(series);
        }
        return batches;
    }

    @Override
    public WriteResponse write(WriteRequest request) {
        Map<String, WriteRequest.Builder> batches = split(request);
        WriteCounters counters = new WriteCounters();
        for (WriteResponse response : parallel(batches.keySet(), id ->
                shards.withLeaderRetry(id, stub -> stub.write(batches.get(id).build())))) {
            counters.add(response);
        }
        return counters.toResponse();
    }

    void admin(Function<TimeSeriesServiceBlockingStub, Empty> operation) {
        parallel(shards.shardIds(), id -> shards.withLeaderRetry(id, operation));
    }

    private static <T> List<T> parallel(Iterable<String> ids, Function<String, T> operation) {
        var calls = new ArrayList<Callable<T>>();
        for (String id : ids) {
            calls.add(() -> {
                try {
                    return operation.apply(id);
                } catch (StatusRuntimeException e) {
                    throw failure(id, e);
                }
            });
        }
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = new ArrayList<T>();
            // Дожидаемся всех шардов даже при частичном отказе.
            for (var future : executor.invokeAll(calls)) {
                results.add(future.get());
            }
            return results;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Status.CANCELLED.withCause(e).asRuntimeException();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException cause) throw cause;
            throw new IllegalStateException(e.getCause());
        }
    }

    private static StatusRuntimeException failure(String id, Throwable error) {
        Status status = Status.fromThrowable(error);
        if (status.getCode() == Status.Code.INVALID_ARGUMENT ||
                status.getCode() == Status.Code.RESOURCE_EXHAUSTED) {
            return status.asRuntimeException();
        }
        return Status.UNAVAILABLE.withDescription("shard " + id + ": " + status.getCode())
                .withCause(error).asRuntimeException();
    }

    @Override
    public Stream openStream() {
        return new RoutedStream();
    }

    private final class RoutedStream implements Stream {
        private final Map<String, ShardStream> streams = new LinkedHashMap<>();

        @Override
        public void send(WriteRequest request) {
            for (var batch : split(request).entrySet()) {
                ShardStream stream = streams.computeIfAbsent(batch.getKey(),
                        id -> new ShardStream(shards.leaderAsyncStub(id)));
                stream.send(batch.getValue().build(), timeoutMs);
            }
            for (ShardStream stream : streams.values()) {
                if (stream.failed()) {
                    finish();
                }
            }
        }

        @Override
        public WriteResponse finish() {
            for (ShardStream stream : streams.values()) stream.complete();
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            WriteCounters counters = new WriteCounters();
            StatusRuntimeException failed = null;
            for (var entry : streams.entrySet()) {
                try {
                    counters.add(entry.getValue().result(deadline));
                } catch (StatusRuntimeException e) {
                    shards.updateLeaderFromRedirect(entry.getKey(), e);
                    failed = failure(entry.getKey(), e);
                }
            }
            if (failed != null) throw failed;
            return counters.toResponse();
        }

        @Override
        public void cancel(Throwable error) {
            for (ShardStream stream : streams.values()) stream.cancel(error);
        }
    }
}

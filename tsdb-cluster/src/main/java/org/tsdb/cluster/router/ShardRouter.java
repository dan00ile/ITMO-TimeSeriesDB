package org.tsdb.cluster.router;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.tsdb.db.DbStats;
import org.tsdb.db.SampleInput;
import org.tsdb.db.TimeSeriesDB;
import org.tsdb.model.Labels;
import org.tsdb.model.OutOfOrderSampleException;
import org.tsdb.model.Query;
import org.tsdb.model.QueryResult;
import org.tsdb.proto.DeleteBeforeRequest;
import org.tsdb.proto.Empty;
import org.tsdb.proto.Label;
import org.tsdb.proto.Sample;
import org.tsdb.proto.TimeSeries;
import org.tsdb.proto.WriteRequest;
import org.tsdb.proto.WriteResponse;

public final class ShardRouter implements TimeSeriesDB {
    private static final int MAX_QUERY_POINTS = 1_000_000;

    private final ShardTable shards;
    private final ShardQueries queries;
    private final ShardedWriteHandler writes;
    private volatile boolean closed;

    public ShardRouter(RouterConfig config) {
        shards = new ShardTable(config);
        queries = new ShardQueries(shards, config.queryTimeoutMs(), MAX_QUERY_POINTS);
        writes = new ShardedWriteHandler(config, shards);
    }

    public WriteHandler writes() {
        checkOpen();
        return writes;
    }

    private void checkOpen() {
        if (closed) throw new IllegalStateException("Router is closed");
    }

    @Override
    public void append(Labels labels, long timestamp, double value) {
        appendBatch(List.of(new SampleInput(labels, timestamp, value)));
    }

    @Override
    public void appendBatch(List<SampleInput> batch) {
        checkOpen();
        Map<Labels, TimeSeries.Builder> series = new LinkedHashMap<>();
        for (SampleInput input : batch) {
            TimeSeries.Builder target = series.computeIfAbsent(input.labels(), ShardRouter::newSeries);
            target.addSamples(Sample.newBuilder().setTimestampMs(input.timestamp()).setValue(input.value()));
        }
        WriteRequest.Builder request = WriteRequest.newBuilder();
        for (TimeSeries.Builder target : series.values()) request.addSeries(target);
        WriteResponse response = writes.write(request.build());
        if (response.getRejected() > 0) {
            throw new RemoteOutOfOrderException(String.join(", ", response.getErrorsList()));
        }
    }

    // Шард возвращает описание ошибки без отдельных полей seriesId, ts и lastTs.
    private static final class RemoteOutOfOrderException extends OutOfOrderSampleException {
        private static final long serialVersionUID = 1L;
        private final String message;

        RemoteOutOfOrderException(String message) {
            super(-1, -1, -1);
            this.message = message;
        }

        @Override
        public String getMessage() {
            return message;
        }
    }

    private static TimeSeries.Builder newSeries(Labels labels) {
        TimeSeries.Builder series = TimeSeries.newBuilder();
        for (var label : labels.labels()) {
            series.addLabels(Label.newBuilder().setName(label.name()).setValue(label.value()));
        }
        return series;
    }

    @Override
    public QueryResult query(Query query) {
        checkOpen();
        return queries.query(query);
    }

    @Override
    public Set<String> labelNames() {
        checkOpen();
        return queries.labelNames();
    }

    @Override
    public Set<String> labelValues(String name) {
        checkOpen();
        return queries.labelValues(name);
    }

    @Override
    public DbStats stats() {
        checkOpen();
        return queries.stats();
    }

    @Override
    public void flush() {
        checkOpen();
        writes.admin(stub -> stub.flush(Empty.getDefaultInstance()));
    }

    @Override
    public void compact() {
        checkOpen();
        writes.admin(stub -> stub.compact(Empty.getDefaultInstance()));
    }

    @Override
    public void deleteBefore(long timestamp) {
        checkOpen();
        var request = DeleteBeforeRequest.newBuilder().setTimestampMs(timestamp).build();
        writes.admin(stub -> stub.deleteBefore(request));
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        shards.close();
        queries.close();
    }
}

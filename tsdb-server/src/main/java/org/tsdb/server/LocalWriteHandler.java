
package org.tsdb.server;

import io.grpc.Metadata;
import io.grpc.Status;
import java.util.List;

import org.tsdb.cluster.ClusterRuntime;
import org.tsdb.cluster.ReplicationConfig;
import org.tsdb.cluster.router.WriteCounters;
import org.tsdb.cluster.router.WriteHandler;
import org.tsdb.db.LocalTimeSeriesDB;
import org.tsdb.db.SampleInput;
import org.tsdb.db.TimeSeriesDB;
import org.tsdb.model.Labels;
import org.tsdb.model.OutOfOrderSampleException;

import org.tsdb.proto.TimeSeries;
import org.tsdb.proto.WriteRequest;
import org.tsdb.proto.WriteResponse;
import org.tsdb.wal.WalPosition;

final class LocalWriteHandler implements WriteHandler {
    private final TimeSeriesDB db;
    private final LocalTimeSeriesDB localDb;
    private final ClusterRuntime cluster;

    LocalWriteHandler(TimeSeriesDB db, ClusterRuntime cluster) {
        this.db = db;
        this.localDb = db instanceof LocalTimeSeriesDB local ? local : null;
        this.cluster = cluster;
    }

    @Override
    public WriteResponse write(WriteRequest request) {
        WriteCounters counters = new WriteCounters();
        writeAll(request, counters);
        return counters.toResponse();
    }

    @Override
    public Stream openStream() {
        return new Stream() {
            private final WriteCounters counters = new WriteCounters();

            @Override
            public void send(WriteRequest request) {
                writeAll(request, counters);
            }

            @Override
            public WriteResponse finish() {
                return counters.toResponse();
            }
        };
    }

    private void writeAll(WriteRequest request, WriteCounters counters) {
        requireLeader();
        WalPosition lastPosition = null;

        for (TimeSeries series : request.getSeriesList()) {

            Labels labels =
                    ProtoMapper.toModelLabels(series.getLabelsList());

            if (labels.metric().isEmpty()
                    || labels.metric().orElseThrow().isBlank()) {
                throw new IllegalArgumentException(
                        "Missing metric name (__name__)");
            }

            for (org.tsdb.proto.Sample sample : series.getSamplesList()) {
                try {
                    requireLeader();
                    if (cluster == null) {
                        db.append(labels, sample.getTimestampMs(), sample.getValue());
                    } else {
                        lastPosition = localDb.appendBatchAt(List.of(new SampleInput(
                                labels, sample.getTimestampMs(), sample.getValue())));
                    }

                    counters.accepted();

                } catch (OutOfOrderSampleException e) {
                    counters.rejected(e.getMessage());
                }
            }
        }
        awaitReplication(lastPosition);
    }

    @Override
    public void requireLeader() {
        if (cluster != null && cluster.config().enabled() && !cluster.isLeader()) {
            Metadata trailers = new Metadata();
            trailers.put(TimeSeriesServiceImpl.LEADER_ADDR, cluster.leaderAddr());
            throw Status.FAILED_PRECONDITION.withDescription("not a leader").asRuntimeException(trailers);
        }
    }

    private void awaitReplication(WalPosition position) {
        if (cluster == null || position == null
                || cluster.config().replication().mode() != ReplicationConfig.Mode.SEMI_SYNC) return;
        ReplicationConfig config = cluster.config().replication();
        try {
            if (!cluster.hub().awaitAcks(position, config.minAcks(), config.ackTimeoutMs())) {
                throw Status.DEADLINE_EXCEEDED.withDescription("replication acknowledgement timeout")
                        .asRuntimeException();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Status.CANCELLED.withDescription("interrupted while waiting for replication")
                    .asRuntimeException();
        }
    }
}

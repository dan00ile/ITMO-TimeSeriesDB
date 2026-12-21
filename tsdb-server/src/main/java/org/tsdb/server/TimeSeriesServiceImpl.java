package org.tsdb.server;

import io.grpc.Metadata;
import io.grpc.stub.StreamObserver;
import java.util.Objects;
import org.tsdb.cluster.ClusterRuntime;
import org.tsdb.cluster.router.WriteHandler;
import org.tsdb.db.LocalTimeSeriesDB;
import org.tsdb.db.TimeSeriesDB;
import org.tsdb.proto.DeleteBeforeRequest;
import org.tsdb.proto.Empty;
import org.tsdb.proto.TimeSeriesServiceGrpc;
import org.tsdb.proto.WriteRequest;
import org.tsdb.proto.WriteResponse;

public final class TimeSeriesServiceImpl
        extends TimeSeriesServiceGrpc.TimeSeriesServiceImplBase {

    public static final Metadata.Key<String> LEADER_ADDR =
            Metadata.Key.of("leader-addr", Metadata.ASCII_STRING_MARSHALLER);

    private final TimeSeriesDB db;
    private final WriteHandler writes;

    public TimeSeriesServiceImpl(TimeSeriesDB db) {
        this(db, new LocalWriteHandler(db, null));
    }

    public TimeSeriesServiceImpl(LocalTimeSeriesDB db, ClusterRuntime cluster) {
        this(db, new LocalWriteHandler(db, Objects.requireNonNull(cluster)));
    }

    public TimeSeriesServiceImpl(TimeSeriesDB db, WriteHandler writes) {
        this.db = Objects.requireNonNull(db);
        this.writes = Objects.requireNonNull(writes);
    }

    @Override
    public void write(
            WriteRequest request,
            StreamObserver<WriteResponse> responseObserver) {

        try {
            responseObserver.onNext(writes.write(request));
            responseObserver.onCompleted();

        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }



    @Override
    public StreamObserver<WriteRequest> writeStream(
            StreamObserver<WriteResponse> responseObserver) {

        WriteHandler.Stream stream = writes.openStream();

        return new StreamObserver<>() {

            private boolean terminated;

            @Override
            public void onNext(WriteRequest request) {
                if (terminated) {
                    return;
                }

                try {
                    stream.send(request);
                } catch (RuntimeException e) {
                    terminated = true;
                    stream.cancel(e);
                    responseObserver.onError(GrpcErrors.toStatus(e));
                }
            }

            @Override
            public void onError(Throwable error) {
                if (!terminated) stream.cancel(error);
                terminated = true;
            }

            @Override
            public void onCompleted() {
                if (terminated) {
                    return;
                }

                terminated = true;
                try {
                    responseObserver.onNext(stream.finish());
                    responseObserver.onCompleted();
                } catch (RuntimeException e) {
                    stream.cancel(e);
                    responseObserver.onError(GrpcErrors.toStatus(e));
                }
            }
        };
    }


    @Override
    public void query(
            org.tsdb.proto.QueryRequest request,
            StreamObserver<org.tsdb.proto.QueryResponse> responseObserver) {

        try {
            org.tsdb.model.Query query = ProtoMapper.toModel(request);

            org.tsdb.model.QueryResult result = db.query(query);

            org.tsdb.proto.QueryResponse response =
                    ProtoMapper.toProto(result);

            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }


    @Override
    public void labelNames(
            org.tsdb.proto.LabelNamesRequest request,
            StreamObserver<org.tsdb.proto.LabelNamesResponse> responseObserver) {

        try {
            var names = db.labelNames();

            var response = org.tsdb.proto.LabelNamesResponse.newBuilder()
                    .addAllNames(names)
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void labelValues(
            org.tsdb.proto.LabelValuesRequest request,
            StreamObserver<org.tsdb.proto.LabelValuesResponse> responseObserver) {

        try {
            var values = db.labelValues(request.getName());

            var response = org.tsdb.proto.LabelValuesResponse.newBuilder()
                    .addAllValues(values)
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void flush(Empty request, StreamObserver<Empty> response) {
        admin(db::flush, response);
    }

    @Override
    public void compact(Empty request, StreamObserver<Empty> response) {
        admin(db::compact, response);
    }

    @Override
    public void deleteBefore(DeleteBeforeRequest request, StreamObserver<Empty> response) {
        admin(() -> db.deleteBefore(request.getTimestampMs()), response);
    }

    private void admin(Runnable operation, StreamObserver<Empty> response) {
        try {
            writes.requireLeader();
            operation.run();
            response.onNext(Empty.getDefaultInstance());
            response.onCompleted();
        } catch (RuntimeException e) {
            response.onError(GrpcErrors.toStatus(e));
        }
    }

    @Override
    public void getStats(
            org.tsdb.proto.Empty request,
            StreamObserver<org.tsdb.proto.Stats> responseObserver) {

        try {
            org.tsdb.db.DbStats stats = db.stats();

            org.tsdb.proto.Stats response =
                    org.tsdb.proto.Stats.newBuilder()
                            .setSeries(stats.numSeries())
                            .setBlocks(stats.numBlocks())
                            .setHeadSamples(stats.headSamples())
                            .setDiskBytes(stats.diskBytes())
                            .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (RuntimeException e) {
            responseObserver.onError(GrpcErrors.toStatus(e));
        }
    }

}

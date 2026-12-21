package org.tsdb.cluster.router;

import io.grpc.Status;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.tsdb.proto.TimeSeriesServiceGrpc.TimeSeriesServiceStub;
import org.tsdb.proto.WriteRequest;
import org.tsdb.proto.WriteResponse;

final class ShardStream implements ClientResponseObserver<WriteRequest, WriteResponse> {
    private final CompletableFuture<WriteResponse> result = new CompletableFuture<>();
    private final Semaphore ready = new Semaphore(0);
    private ClientCallStreamObserver<WriteRequest> call;
    private WriteResponse response;

    ShardStream(TimeSeriesServiceStub stub) {
        stub.writeStream(this);
    }

    @Override
    public void beforeStart(ClientCallStreamObserver<WriteRequest> call) {
        this.call = call;
        call.setOnReadyHandler(ready::release);
    }

    @Override
    public void onNext(WriteResponse response) {
        this.response = response;
    }

    @Override
    public void onCompleted() {
        result.complete(response);
    }

    @Override
    public void onError(Throwable error) {
        result.completeExceptionally(error);
        ready.release();
    }

    void send(WriteRequest request, long timeoutMs) {
        try {
            ready.drainPermits();
            while (!result.isDone() && !call.isReady()) {
                if (!ready.tryAcquire(timeoutMs, TimeUnit.MILLISECONDS)) {
                    onError(Status.DEADLINE_EXCEEDED.asRuntimeException());
                    call.cancel("shard stalled", null);
                    return;
                }
            }
            if (!result.isDone()) call.onNext(request);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Status.CANCELLED.withCause(e).asRuntimeException();
        }
    }

    boolean failed() {
        return result.isCompletedExceptionally();
    }

    void complete() {
        if (!result.isDone()) call.onCompleted();
    }

    WriteResponse result(long deadline) {
        try {
            return result.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (ExecutionException e) {
            throw Status.fromThrowable(e.getCause()).asRuntimeException(Status.trailersFromThrowable(e.getCause()));
        } catch (TimeoutException e) {
            throw Status.DEADLINE_EXCEEDED.asRuntimeException();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Status.CANCELLED.withCause(e).asRuntimeException();
        }
    }

    void cancel(Throwable error) {
        if (!result.isDone()) call.cancel("client stopped", error);
    }
}

package org.tsdb.cluster.router;

import org.tsdb.proto.WriteRequest;
import org.tsdb.proto.WriteResponse;

public interface WriteHandler {
    WriteResponse write(WriteRequest request);

    Stream openStream();

    default void requireLeader() {}

    interface Stream {
        void send(WriteRequest request);
        WriteResponse finish();
        default void cancel(Throwable error) {}
    }
}

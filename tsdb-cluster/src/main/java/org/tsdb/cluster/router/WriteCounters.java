
package org.tsdb.cluster.router;

import org.tsdb.proto.WriteResponse;

import java.util.ArrayList;
import java.util.List;

public final class WriteCounters {

    private static final int MAX_ERRORS = 10;

    private long accepted;
    private long rejected;

    private final List<String> errors = new ArrayList<>();

    public void accepted() {
        accepted++;
    }

    public void rejected(String message) {
        rejected++;

        if (errors.size() < MAX_ERRORS) {
            errors.add(message);
        }
    }

    void add(WriteResponse response) {
        accepted += response.getAccepted();
        rejected += response.getRejected();
        for (String error : response.getErrorsList()) {
            if (errors.size() == MAX_ERRORS) break;
            errors.add(error);
        }
    }

    public WriteResponse toResponse() {
        return WriteResponse.newBuilder()
                .setAccepted(accepted)
                .setRejected(rejected)
                .addAllErrors(errors)
                .build();
    }
}

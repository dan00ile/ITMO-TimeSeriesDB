package org.tsdb.cluster;

import com.fasterxml.jackson.annotation.JsonProperty;

public record ReplicationConfig(Mode mode, int minAcks, long ackTimeoutMs) {
    public static final ReplicationConfig DEFAULT = new ReplicationConfig(Mode.ASYNC, 1, 2000);

    public ReplicationConfig {
        mode = mode == null ? Mode.ASYNC : mode;
        if (minAcks < 0 || ackTimeoutMs < 0) {
            throw new IllegalArgumentException("minAcks and ackTimeoutMs must be non-negative");
        }
        if (mode == Mode.SEMI_SYNC && minAcks == 0) {
            throw new IllegalArgumentException("semi-sync requires minAcks > 0");
        }
    }

    public enum Mode {
        @JsonProperty("async") ASYNC,
        @JsonProperty("semi-sync") SEMI_SYNC
    }
}

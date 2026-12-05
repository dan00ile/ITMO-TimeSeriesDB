package org.tsdb.cluster;

public record ElectionConfig(boolean enabled, long failureTimeoutMs, long pollIntervalMs) {
    public static final ElectionConfig DISABLED = new ElectionConfig(false, 5000, 500);

    public ElectionConfig {
        if (failureTimeoutMs <= 0 || pollIntervalMs <= 0) {
            throw new IllegalArgumentException("election timeouts must be positive");
        }
    }
}

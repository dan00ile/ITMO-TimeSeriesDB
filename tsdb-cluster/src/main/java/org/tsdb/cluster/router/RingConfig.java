package org.tsdb.cluster.router;

public record RingConfig(int virtualNodes) {

    public static final RingConfig DEFAULT = new RingConfig(128);

    public RingConfig {
        if (virtualNodes <= 0) {
            throw new IllegalArgumentException(
                    "virtualNodes must be positive"
            );
        }
    }
}
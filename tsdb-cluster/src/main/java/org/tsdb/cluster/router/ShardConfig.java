package org.tsdb.cluster.router;

import java.util.List;

public record ShardConfig(
        String id,
        String leader,
        List<String> replicas
) {
    public ShardConfig {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("Shard id is required");
        }

        if (leader == null || leader.isBlank()) {
            throw new IllegalArgumentException("Leader address is required");
        }

        replicas = replicas == null
                ? List.of()
                : List.copyOf(replicas);
    }
}
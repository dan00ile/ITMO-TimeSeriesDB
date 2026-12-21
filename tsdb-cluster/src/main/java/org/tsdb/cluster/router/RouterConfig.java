package org.tsdb.cluster.router;

import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.List;

public record RouterConfig(
        List<ShardConfig> shards,
        RingConfig ring,
        boolean readFromReplicas,
        long queryTimeoutMs
) {
    public RouterConfig {
        if (shards == null || shards.isEmpty()) {
            throw new IllegalArgumentException("Shards are required");
        }

        shards = List.copyOf(shards);

        long uniqueIds = shards.stream()
                .map(ShardConfig::id)
                .distinct()
                .count();

        if (uniqueIds != shards.size()) {
            throw new IllegalArgumentException("Duplicate shard ids");
        }

        ring = ring == null ? RingConfig.DEFAULT : ring;

        if (queryTimeoutMs < 0) {
            throw new IllegalArgumentException("Invalid timeout");
        }

        if (queryTimeoutMs == 0) {
            queryTimeoutMs = 5000;
        }
    }

    public static RouterConfig readYaml(Path path) {
        try {
            return YAMLMapper.builder()
                    .propertyNamingStrategy(
                            PropertyNamingStrategies.SNAKE_CASE
                    )
                    .build()
                    .readValue(path.toFile(), RouterConfig.class);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "Cannot read router config " + path, e
            );
        }
    }

    public List<String> shardIds() {
        return shards.stream()
                .map(ShardConfig::id)
                .toList();
    }
}
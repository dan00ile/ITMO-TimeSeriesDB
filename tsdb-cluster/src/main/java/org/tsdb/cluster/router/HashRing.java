
package org.tsdb.cluster.router;

import org.tsdb.model.Labels;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

public final class HashRing {

    private final NavigableMap<Long, String> ring = new TreeMap<>();

    public HashRing(List<String> shardIds, int virtualNodes) {
        if (shardIds.isEmpty() || virtualNodes <= 0) {
            throw new IllegalArgumentException(
                    "Shards and virtual nodes are required"
            );
        }

        for (String id : shardIds) {
            for (int i = 0; i < virtualNodes; i++) {
                long position = hash("shard:" + id + "#" + i);

                if (ring.putIfAbsent(position, id) != null) {
                    throw new IllegalArgumentException(
                            "Duplicate virtual node or hash collision"
                    );
                }
            }
        }
    }

    public String lookup(Labels labels) {
        long position = hash(labels.canonical());

        Map.Entry<Long, String> entry = ring.ceilingEntry(position);

        if (entry == null) {
            entry = ring.firstEntry();
        }

        return entry.getValue();
    }

    static long hash(String value) {
        // FNV-1a 64-bit
        long h = 0xcbf29ce484222325L;

        for (byte b : value.getBytes(StandardCharsets.UTF_8)) {
            h ^= (b & 0xFF);
            h *= 0x100000001b3L;
        }

        // MurmurHash3 fmix64
        h ^= h >>> 33;
        h *= 0xff51afd7ed558ccdL;
        h ^= h >>> 33;
        h *= 0xc4ceb9fe1a85ec53L;
        h ^= h >>> 33;

        return h;
    }
}

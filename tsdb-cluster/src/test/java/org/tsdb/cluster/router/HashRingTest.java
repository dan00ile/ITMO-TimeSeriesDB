package org.tsdb.cluster.router;

import org.junit.jupiter.api.Test;
import org.tsdb.model.Labels;

import java.util.List;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class HashRingTest {

    private static final int SERIES = 10_000;
    private static final int VIRTUAL_NODES = 128;

    @Test
    void uniformDistribution() {
        HashRing ring = new HashRing(
                List.of("s0", "s1", "s2"), VIRTUAL_NODES
        );

        Map<String, Integer> counts = new HashMap<>();

        for (int i = 0; i < SERIES; i++) {
            Labels labels = Labels.of("cpu_usage", "host", "web-" + i);
            counts.merge(ring.lookup(labels), 1, Integer::sum);
        }

        double expected = SERIES / 3.0;

        for (String shard : List.of("s0", "s1", "s2")) {
            int actual = counts.getOrDefault(shard, 0);

            assertEquals(expected, actual, expected * 0.1);
        }

        System.out.println("Distribution: " + counts);
    }

    @Test
    void addingShardMinimizesRebalancing() {
        HashRing before = new HashRing(
                List.of("s0", "s1", "s2"), VIRTUAL_NODES
        );

        HashRing after = new HashRing(
                List.of("s0", "s1", "s2", "s3"), VIRTUAL_NODES
        );

        int moved = 0;

        for (int i = 0; i < SERIES; i++) {
            Labels labels = Labels.of("cpu_usage", "host", "web-" + i);

            String oldShard = before.lookup(labels);
            String newShard = after.lookup(labels);

            if (!oldShard.equals(newShard)) {
                assertEquals("s3", newShard);
                moved++;
            }
        }

        double ratio = (double) moved / SERIES;

        assertEquals(0.25, ratio, 0.05);

        System.out.println("Moved: " + ratio * 100 + "%");
    }

    @Test
    void labelOrderDoesNotAffectShard() {
        HashRing ring = new HashRing(
                List.of("s0", "s1", "s2"), VIRTUAL_NODES
        );

        Labels first = Labels.of(
                "cpu_usage", "host", "web-1", "core", "0"
        );

        Labels second = Labels.of(
                "cpu_usage", "core", "0", "host", "web-1"
        );

        assertEquals(ring.lookup(first), ring.lookup(second));
    }

    @Test
    void randomSeriesDistribution() {
        HashRing ring = new HashRing(
                List.of("s0", "s1", "s2"), VIRTUAL_NODES
        );

        java.util.Random random = new java.util.Random(42);
        Map<String, Integer> counts = new HashMap<>();

        for (int i = 0; i < SERIES; i++) {
            Labels labels = Labels.of(
                    "cpu_usage",
                    "host",
                    Long.toUnsignedString(random.nextLong())
            );

            counts.merge(ring.lookup(labels), 1, Integer::sum);
        }

        double expected = SERIES / 3.0;

        for (String shard : List.of("s0", "s1", "s2")) {
            assertEquals(
                    expected,
                    counts.getOrDefault(shard, 0),
                    expected * 0.1
            );
        }
    }
}
package org.tsdb.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NodeConfigTest {
    @TempDir Path dir;

    @Test
    void emptyEnvironmentKeepsStandaloneMode() {
        NodeConfig config = NodeConfig.fromEnv(Map.of());
        assertFalse(config.enabled());
        assertEquals(Role.LEADER, config.role());
        assertEquals(ReplicationConfig.Mode.ASYNC, config.replication().mode());
    }

    @Test
    void readsYamlAndEnvironmentOverrides() throws Exception {
        Path file = dir.resolve("node.yaml");
        Files.writeString(file, """
                node_id: n2
                role: follower
                listen: 0.0.0.0:2222
                leader_addr: n1:2222
                replication:
                  mode: semi-sync
                  min_acks: 1
                  ack_timeout_ms: 1500
                peers:
                  n1: n1:2222
                  n2: n2:2222
                  n3: n3:2222
                election:
                  enabled: false
                  failure_timeout_ms: 5000
                  poll_interval_ms: 500
                """);
        NodeConfig config = NodeConfig.fromEnv(Map.of(
                "TSDB_NODE_CONFIG", file.toString(),
                "TSDB_REPLICATION_MODE", "async",
                "TSDB_AUTO_ELECTION", "true"));
        assertEquals("n2", config.nodeId());
        assertEquals(Role.FOLLOWER, config.role());
        assertEquals(ReplicationConfig.Mode.ASYNC, config.replication().mode());
        assertEquals(1500, config.replication().ackTimeoutMs());
        assertEquals("n2:2222", config.selfAddr());
        assertTrue(config.election().enabled());
        assertEquals(3, config.peers().size());
    }

    @Test
    void parsesPeersAndSemiSyncFromEnvironment() {
        NodeConfig config = NodeConfig.fromEnv(Map.of(
                "TSDB_NODE_ID", "n1",
                "TSDB_ROLE", "leader",
                "TSDB_LEADER_ADDR", "n1:2222",
                "TSDB_REPLICATION_MODE", "semi-sync",
                "TSDB_REPLICATION_MIN_ACKS", "2",
                "TSDB_PEERS", "n1=n1:2222,n2=n2:2222,n3=n3:2222"));
        assertEquals(ReplicationConfig.Mode.SEMI_SYNC, config.replication().mode());
        assertEquals(2, config.replication().minAcks());
        assertEquals("n3:2222", config.peers().get("n3"));
    }

    @Test
    void rejectsInvalidFollowerAndElectionSettings() {
        assertThrows(IllegalArgumentException.class, () -> NodeConfig.fromEnv(Map.of(
                "TSDB_NODE_ID", "n2", "TSDB_ROLE", "follower")));
        assertThrows(IllegalArgumentException.class, () -> NodeConfig.fromEnv(Map.of(
                "TSDB_NODE_ID", "n1", "TSDB_AUTO_ELECTION", "true",
                "TSDB_PEERS", "n1=n1:2222,n2=n2:2222")));
    }
}

package org.tsdb.cluster;

import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

public record NodeConfig(
        String nodeId,
        Role role,
        String listen,
        String leaderAddr,
        ReplicationConfig replication,
        Map<String, String> peers,
        ElectionConfig election
) {
    public NodeConfig {
        nodeId = Objects.requireNonNull(nodeId, "nodeId").trim();
        role = role == null ? Role.LEADER : role;
        listen = listen == null || listen.isBlank() ? "0.0.0.0:2222" : listen.trim();
        leaderAddr = leaderAddr == null ? "" : leaderAddr.trim();
        replication = replication == null ? ReplicationConfig.DEFAULT : replication;
        peers = peers == null ? Map.of() : Map.copyOf(peers);
        election = election == null ? ElectionConfig.DISABLED : election;
        listenPort(listen);
        if (role == Role.FOLLOWER && enabled(nodeId) && leaderAddr.isBlank()) {
            throw new IllegalArgumentException("leaderAddr is required for a follower");
        }
        if (election.enabled() && peers.size() < 3) {
            throw new IllegalArgumentException("automatic election requires at least three peers");
        }
    }

    public NodeConfig(String nodeId, Role role, String listen, String leaderAddr,
                      ReplicationConfig replication) {
        this(nodeId, role, listen, leaderAddr, replication, Map.of(), ElectionConfig.DISABLED);
    }

    public static NodeConfig fromEnv() {
        return fromEnv(System.getenv());
    }

    public static NodeConfig fromEnv(Map<String, String> env) {
        String configFile = value(env, "TSDB_NODE_CONFIG", "");
        NodeConfig file = configFile.isEmpty() ? standalone() : readYaml(Path.of(configFile));
        String nodeId = value(env, "TSDB_NODE_ID", file.nodeId());
        Role role = Role.valueOf(value(env, "TSDB_ROLE", file.role().name())
                .trim().toUpperCase(Locale.ROOT));
        String listen = value(env, "TSDB_LISTEN", file.listen());
        String leaderAddr = value(env, "TSDB_LEADER_ADDR", file.leaderAddr());
        ReplicationConfig replication = new ReplicationConfig(
                ReplicationConfig.Mode.valueOf(value(env, "TSDB_REPLICATION_MODE", file.replication().mode().name())
                        .trim().toUpperCase(Locale.ROOT).replace('-', '_')),
                integer(env, "TSDB_REPLICATION_MIN_ACKS", file.replication().minAcks()),
                longValue(env, "TSDB_REPLICATION_ACK_TIMEOUT_MS", file.replication().ackTimeoutMs()));
        Map<String, String> peers = peers(value(env, "TSDB_PEERS", ""));
        if (peers.isEmpty()) peers = file.peers();
        ElectionConfig election = new ElectionConfig(
                bool(env, "TSDB_AUTO_ELECTION", file.election().enabled()),
                longValue(env, "TSDB_ELECTION_FAILURE_TIMEOUT_MS", file.election().failureTimeoutMs()),
                longValue(env, "TSDB_ELECTION_POLL_INTERVAL_MS", file.election().pollIntervalMs()));
        return new NodeConfig(nodeId, role, listen, leaderAddr, replication, peers, election);
    }

    public boolean enabled() {
        return enabled(nodeId);
    }

    public int listenPort() {
        return listenPort(listen);
    }

    public String selfAddr() {
        String configured = peers.get(nodeId);
        if (configured != null) return configured;
        if (role == Role.LEADER && !leaderAddr.isBlank()) return leaderAddr;
        int colon = listen.lastIndexOf(':');
        return nodeId + listen.substring(colon);
    }

    private static NodeConfig readYaml(Path path) {
        if (!Files.exists(path)) {
            throw new IllegalArgumentException("node config does not exist: " + path);
        }
        ObjectMapper yaml = YAMLMapper.builder()
                .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
                .enable(MapperFeature.ACCEPT_CASE_INSENSITIVE_ENUMS)
                .build();
        try {
            return yaml.readValue(path.toFile(), NodeConfig.class);
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read node config " + path, e);
        }
    }

    private static NodeConfig standalone() {
        return new NodeConfig("", Role.LEADER, "", "", ReplicationConfig.DEFAULT);
    }

    private static boolean enabled(String nodeId) {
        return !nodeId.isBlank();
    }

    private static int listenPort(String listen) {
        int colon = listen.lastIndexOf(':');
        if (colon < 0) throw new IllegalArgumentException("listen must be host:port");
        try {
            int port = Integer.parseInt(listen.substring(colon + 1));
            if (port < 0 || port > 65535) throw new NumberFormatException();
            return port;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid listen port in " + listen);
        }
    }

    private static Map<String, String> peers(String value) {
        Map<String, String> result = new LinkedHashMap<>();
        if (value.isBlank()) return result;
        for (String peer : value.split(",")) {
            String[] parts = peer.trim().split("=", 2);
            if (parts.length != 2 || parts[0].isBlank() || parts[1].isBlank()) {
                throw new IllegalArgumentException("TSDB_PEERS must contain id=host:port entries");
            }
            result.put(parts[0].trim(), parts[1].trim());
        }
        return Map.copyOf(result);
    }

    private static String value(Map<String, String> env, String name, String fallback) {
        String value = env.get(name);
        return value == null || value.isBlank() ? fallback : value.trim();
    }

    private static int integer(Map<String, String> env, String name, int fallback) {
        try {
            return Integer.parseInt(value(env, name, String.valueOf(fallback)));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be an integer", e);
        }
    }

    private static long longValue(Map<String, String> env, String name, long fallback) {
        try {
            return Long.parseLong(value(env, name, String.valueOf(fallback)));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be an integer", e);
        }
    }

    private static boolean bool(Map<String, String> env, String name, boolean fallback) {
        String value = value(env, name, String.valueOf(fallback));
        if (!value.equalsIgnoreCase("true") && !value.equalsIgnoreCase("false")) {
            throw new IllegalArgumentException(name + " must be true or false");
        }
        return Boolean.parseBoolean(value);
    }
}

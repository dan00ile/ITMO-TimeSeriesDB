package org.tsdb.cluster;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.tsdb.db.LocalTimeSeriesDB;
import org.tsdb.wal.FileWal;
import org.tsdb.wal.WalPosition;

public final class ClusterRuntime implements AutoCloseable {
    private final NodeConfig config;
    private final LocalTimeSeriesDB db;
    private final Function<String, ReplicationTransport> transports;
    private final Function<String, ManagedChannel> electionChannels;
    private final AtomicReference<Role> role;
    private final AtomicReference<String> leaderId;
    private final AtomicReference<String> leaderAddr;
    private final ReplicationHub hub = new ReplicationHub();
    private volatile FollowerLoop follower;
    private LeaderElector elector;
    private boolean closed;

    public ClusterRuntime(NodeConfig config, LocalTimeSeriesDB db) {
        this(config, db, GrpcReplicationTransport::new);
    }

    public ClusterRuntime(NodeConfig config, LocalTimeSeriesDB db,
                          Function<String, ReplicationTransport> transports) {
        this(config, db, transports, addr -> ManagedChannelBuilder.forTarget(addr).usePlaintext().build());
    }

    public ClusterRuntime(NodeConfig config, LocalTimeSeriesDB db,
                          Function<String, ReplicationTransport> transports,
                          Function<String, ManagedChannel> electionChannels) {
        this.config = Objects.requireNonNull(config, "config");
        this.db = Objects.requireNonNull(db, "db");
        this.transports = Objects.requireNonNull(transports, "transports");
        this.electionChannels = Objects.requireNonNull(electionChannels, "electionChannels");
        role = new AtomicReference<>(config.role());
        leaderAddr = new AtomicReference<>(config.leaderAddr().isBlank()
                ? config.selfAddr() : config.leaderAddr());
        leaderId = new AtomicReference<>(config.role() == Role.LEADER ? config.nodeId() : config.peers().entrySet()
                .stream().filter(peer -> peer.getValue().equals(leaderAddr.get()))
                .map(Map.Entry::getKey).findFirst().orElse(""));
        if (config.enabled() && db.wal() instanceof FileWal wal) {
            wal.setAppendListener(hub::onAppend);
            wal.setWalRetentionFloor(hub::retentionFloor);
        }
    }

    public synchronized void start() {
        if (closed) throw new IllegalStateException("cluster is closed");
        if (config.enabled() && role.get() == Role.FOLLOWER && follower == null) {
            startFollower(false);
        }
        if (config.enabled() && config.election().enabled() && elector == null) {
            elector = new LeaderElector(config, this, electionChannels);
            elector.start();
        }
    }

    public NodeConfig config() { return config; }
    public LocalTimeSeriesDB db() { return db; }
    public ReplicationHub hub() { return hub; }
    public Role role() { return role.get(); }
    public String leaderId() { return leaderId.get(); }
    public String leaderAddr() { return leaderAddr.get(); }
    public boolean isLeader() { return role.get() == Role.LEADER; }

    public boolean followerConnected() {
        FollowerLoop current = follower;
        return current != null && current.connected();
    }

    public ReplicationProgress progress() {
        FollowerLoop current = follower;
        if (current != null) return current.progress();
        WalPosition position = localPosition();
        return new ReplicationProgress(position, db.maxTimestamp());
    }

    public WalPosition localPosition() {
        return db.wal() instanceof FileWal wal ? wal.lastPosition().orElse(null) : null;
    }

    public synchronized void promote() {
        ensureOpen();
        if (isLeader()) return;
        FollowerLoop current = Objects.requireNonNull(follower, "follower loop is not running");
        new ClusterController(current, () -> {
            role.set(Role.LEADER);
            leaderId.set(config.nodeId());
            leaderAddr.set(config.selfAddr());
        }).promote();
        follower = null;
    }

    public synchronized void setLeader(String newLeaderId, String newLeaderAddr) {
        ensureOpen();
        if (newLeaderId.isBlank() || newLeaderAddr.isBlank()) {
            throw new IllegalArgumentException("leader id and address are required");
        }
        if (newLeaderId.equals(config.nodeId())) {
            promote();
            return;
        }
        if (!isLeader() && newLeaderAddr.equals(leaderAddr.get())) {
            leaderId.set(newLeaderId);
            return;
        }
        FollowerLoop old = follower;
        if (old != null) old.close();
        follower = null;
        role.set(Role.FOLLOWER);
        leaderId.set(newLeaderId);
        leaderAddr.set(newLeaderAddr);
        startFollower(true);
    }

    private void startFollower(boolean resetPosition) {
        if (resetPosition) {
            try {
                Files.deleteIfExists(db.paths().dataDir().resolve("replication.state"));
            } catch (IOException e) {
                throw new UncheckedIOException("cannot reset replication state", e);
            }
        }
        follower = new FollowerLoop(config.nodeId(), db, transports.apply(leaderAddr.get()));
        follower.start();
    }

    private void ensureOpen() {
        if (closed) throw new IllegalStateException("cluster is closed");
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        if (elector != null) elector.close();
        if (follower != null) follower.close();
        follower = null;
        closed = true;
    }
}

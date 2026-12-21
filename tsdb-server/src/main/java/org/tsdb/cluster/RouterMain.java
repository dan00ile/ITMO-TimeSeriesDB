package org.tsdb.cluster;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.tsdb.cluster.router.RouterConfig;
import org.tsdb.cluster.router.ShardRouter;
import org.tsdb.server.ServerConfig;
import org.tsdb.server.TimeSeriesServiceImpl;

public final class RouterMain {
    private RouterMain() {}

    public static void main(String[] args) throws IOException, InterruptedException {
        Path path = Path.of(args.length == 0 ? "router.yml" : args[0]);
        RouterConfig config = RouterConfig.readYaml(path);
        HealthStatusManager health = new HealthStatusManager();
        var router = new ShardRouter(config);
        try (router;
             var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Server server = ServerBuilder.forPort(ServerConfig.fromEnv().port())
                    .addService(new TimeSeriesServiceImpl(router, router.writes()))
                    .addService(health.getHealthService())
                    .addService(ProtoReflectionServiceV1.newInstance())
                    .maxInboundMessageSize(16 * 1024 * 1024)
                    .executor(executor)
                    .build().start();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                health.enterTerminalState();
                server.shutdown();
                try {
                    if (!server.awaitTermination(5, TimeUnit.SECONDS)) server.shutdownNow();
                } catch (InterruptedException e) {
                    server.shutdownNow();
                    Thread.currentThread().interrupt();
                } finally {
                    router.close();
                }
            }));
            health.setStatus("", HealthCheckResponse.ServingStatus.SERVING);
            server.awaitTermination();
        }
    }
}


package org.tsdb.server;

import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionService;
import io.grpc.health.v1.HealthCheckResponse;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.tsdb.cluster.ClusterRuntime;
import org.tsdb.cluster.NodeConfig;
import org.tsdb.cluster.ReplicationServiceImpl;
import org.tsdb.db.LocalTimeSeriesDB;
import org.tsdb.server.prometheus.PrometheusHttpServer;

public final class Main {

    private static final Logger LOG =
            LoggerFactory.getLogger(Main.class);

    private static final int MAX_MESSAGE_BYTES = 16 * 1024 * 1024;

    private Main() {
    }

    public static void main(String[] args)
            throws IOException, InterruptedException {

        NodeConfig nodeConfig = NodeConfig.fromEnv();
        ServerConfig cfg = ServerConfig.fromEnv();
        String explicitPort = System.getenv("TSDB_PORT");
        if (nodeConfig.enabled() && (explicitPort == null || explicitPort.isBlank())) {
            cfg = cfg.withPort(nodeConfig.listenPort());
        }

        LocalTimeSeriesDB db = LocalTimeSeriesDB.open(cfg.toDbOptions());
        ClusterRuntime cluster = new ClusterRuntime(nodeConfig, db);

        HealthStatusManager health = new HealthStatusManager();
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

        ServerBuilder<?> serverBuilder = ServerBuilder.forPort(cfg.port())
                .addService(new TimeSeriesServiceImpl(db, cluster));
        if (nodeConfig.enabled()) {
            serverBuilder.addService(new ReplicationServiceImpl(cluster));
        }
        Server server = serverBuilder
                .addService(health.getHealthService())
                .addService(ProtoReflectionService.newInstance())
                .intercept(new SlowRequestInterceptor())
                .maxInboundMessageSize(MAX_MESSAGE_BYTES)
                .executor(executor)
                .build()
                .start();
        cluster.start();

        // Сервер готов принимать запросы
        health.setStatus(
                "",
                HealthCheckResponse.ServingStatus.SERVING
        );

        LOG.info("tsdb-server started on port {}, {}",
                server.getPort(), cfg);

        // HTTP для Prometheus remote read — включается TSDB_HTTP_PORT
        PrometheusHttpServer http = cfg.httpPort() > 0
                ? PrometheusHttpServer.start(cfg.httpPort(), db)
                : null;
        if (http != null) {
            LOG.info("Prometheus remote read on http://0.0.0.0:{}{}",
                    http.port(), PrometheusHttpServer.READ_PATH);
        }

        // Обработка остановки приложения
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {

            LOG.info("Shutting down tsdb-server...");

            // Сообщаем, что сервер прекращает работу
            health.enterTerminalState();

            // Перестаём принимать новые запросы
            server.shutdown();
            if (http != null) {
                http.close();
            }

            try {
                // Даём текущим запросам завершиться
                if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                }
            } catch (InterruptedException e) {
                server.shutdownNow();
                Thread.currentThread().interrupt();
            } finally {
                cluster.close();
                executor.shutdownNow();
                db.close();
            }

            LOG.info("tsdb-server stopped");

        }, "tsdb-shutdown"));

        // Основной поток ожидает завершения сервера
        server.awaitTermination();
    }
}

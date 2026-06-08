package com.batch.eval.api;

import com.batch.eval.config.EngineConfig;
import com.batch.eval.ingestion.BatchInputFile;
import com.batch.eval.job.JobService;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.Executors;

public final class HttpApiServer implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(HttpApiServer.class);

    private final HttpServer server;

    public HttpApiServer(EngineConfig config, JobService jobService) throws IOException {
        int port = config.server().port();
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/", new JobApiHandler(jobService));
        server.setExecutor(Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "http-api");
            t.setDaemon(true);
            return t;
        }));
        server.start();
        log.info("HTTP API listening on port {}", port);
        log.info("  POST /jobs                         -> ingest {} (returns jobId immediately)", BatchInputFile.NAME);
        log.info("  GET  /job/{{id}}/status            -> track progress");
        log.info("  GET  /job/{{id}}/download          -> compiled success array + row errors");
    }

    public int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(0);
        log.info("HTTP API stopped");
    }
}

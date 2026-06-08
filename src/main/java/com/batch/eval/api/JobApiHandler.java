package com.batch.eval.api;

import com.batch.eval.api.dto.ErrorResponse;
import com.batch.eval.api.dto.JobDownloadResponse;
import com.batch.eval.api.dto.JobStatusResponse;
import com.batch.eval.api.dto.JobSubmitResponse;
import com.batch.eval.ingestion.BatchFileIngestionService;
import com.batch.eval.ingestion.BatchInputFile;
import com.batch.eval.job.JobNotFoundException;
import com.batch.eval.job.JobRecord;
import com.batch.eval.job.JobService;
import com.batch.eval.job.JobState;
import com.batch.eval.job.RowError;
import com.batch.eval.util.JsonSupport;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.List;

public final class JobApiHandler implements HttpHandler {
    private static final Logger log = LoggerFactory.getLogger(JobApiHandler.class);
    private static final ObjectMapper mapper = JsonSupport.mapper();

    private final JobService jobService;
    private final Path batchInputFile;

    public JobApiHandler(JobService jobService) {
        this(jobService, Path.of(".").toAbsolutePath().normalize());
    }

    JobApiHandler(JobService jobService, Path workspaceRoot) {
        this.jobService = jobService;
        this.batchInputFile = BatchFileIngestionService.resolveInWorkspace(workspaceRoot);
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();

            if ("POST".equalsIgnoreCase(method) && "/jobs".equals(path)) {
                handleSubmit(exchange);
                return;
            }
            if ("GET".equalsIgnoreCase(method) && path.matches("/job/[^/]+/status")) {
                String jobId = extractJobId(path, "/status");
                handleStatus(exchange, jobId);
                return;
            }
            if ("GET".equalsIgnoreCase(method) && path.matches("/job/[^/]+/download")) {
                String jobId = extractJobId(path, "/download");
                handleDownload(exchange, jobId);
                return;
            }

            sendJson(exchange, 404, new ErrorResponse("not_found", "Unknown route: " + method + " " + path));
        } catch (JobNotFoundException e) {
            sendJson(exchange, 404, new ErrorResponse("job_not_found", e.getMessage()));
        } catch (IllegalArgumentException e) {
            sendJson(exchange, 400, new ErrorResponse("bad_request", e.getMessage()));
        } catch (Exception e) {
            log.error("API error", e);
            sendJson(exchange, 500, new ErrorResponse("internal_error", e.getMessage()));
        }
    }

    private void handleSubmit(HttpExchange exchange) throws Exception {
        String jobId = jobService.submitBatch(batchInputFile);
        JobRecord job = jobService.requireJob(jobId);
        sendJson(exchange, 202, new JobSubmitResponse(
                jobId,
                job.state(),
                job.totalPrompts(),
                "Job accepted from " + BatchInputFile.NAME + "; execution running in background"
        ));
    }

    private void handleStatus(HttpExchange exchange, String jobId) throws IOException {
        JobRecord job = jobService.requireJob(jobId);
        List<RowError> recentErrors = job.recentErrors();

        sendJson(exchange, 200, new JobStatusResponse(
                job.jobId(),
                job.state(),
                job.sourceFile(),
                job.totalPrompts(),
                job.completedCount(),
                job.successCount(),
                job.failureCount(),
                job.progressFraction() * 100.0,
                job.createdAt(),
                job.startedAt(),
                job.completedAt(),
                job.failureReason(),
                recentErrors
        ));
    }

    private void handleDownload(HttpExchange exchange, String jobId) throws IOException {
        JobRecord job = jobService.requireJob(jobId);
        if (job.state() != JobState.COMPLETED && job.state() != JobState.FAILED) {
            sendJson(exchange, 409, new ErrorResponse(
                    "job_not_ready",
                    "Job is still " + job.state() + "; poll GET /job/" + jobId + "/status"
            ));
            return;
        }

        sendJson(exchange, 200, new JobDownloadResponse(
                job.jobId(),
                job.state(),
                job.totalPrompts(),
                job.successCount(),
                job.loadCompiledSuccesses(),
                job.loadAllErrors()
        ));
    }

    private static String extractJobId(String path, String suffix) {
        // /job/{id}/status
        String withoutSuffix = path.substring(0, path.length() - suffix.length());
        return withoutSuffix.substring("/job/".length());
    }

    private static void sendJson(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] payload = mapper.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, payload.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(payload);
        }
    }
}

package com.batch.eval.report;

import com.batch.eval.model.BatchReport;
import com.batch.eval.util.JsonSupport;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.format.DateTimeFormatter;

public final class JsonReportWriter {
    private static final Logger log = LoggerFactory.getLogger(JsonReportWriter.class);
    private static final ObjectMapper mapper = JsonSupport.mapper()
            .enable(SerializationFeature.INDENT_OUTPUT);

    public Path write(BatchReport report, Path outputDir) throws IOException {
        Files.createDirectories(outputDir);
        String timestamp = DateTimeFormatter.ISO_INSTANT.format(report.startedAt()).replace(":", "-");
        Path outputFile = outputDir.resolve("batch-report-" + timestamp + "-" + report.runId().substring(0, 8) + ".json");
        mapper.writeValue(outputFile.toFile(), report);
        log.info("Wrote structured report to {}", outputFile.toAbsolutePath());
        return outputFile;
    }
}

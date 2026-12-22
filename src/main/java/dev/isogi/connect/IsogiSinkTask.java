package dev.isogi.connect;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.ErrantRecordReporter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;

public final class IsogiSinkTask extends SinkTask {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private IsogiSinkConnectorConfig config;
    private IsogiEventMapper mapper;
    private HttpClient httpClient;
    private URI ingestUri;
    private ErrantRecordReporter reporter;

    @Override
    public String version() {
        return IsogiSinkConnector.VERSION;
    }

    @Override
    public void start(Map<String, String> props) {
        this.config = new IsogiSinkConnectorConfig(props);
        this.mapper = new IsogiEventMapper(this.config);
        this.ingestUri = URI.create(this.config.ingestUrl());
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(this.config.httpTimeoutMs()))
                .build();

        if (context != null) {
            try {
                this.reporter = context.errantRecordReporter();
            } catch (NoSuchMethodError | UnsupportedOperationException ignored) {
                this.reporter = null;
            }
        }
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        if (records == null || records.isEmpty()) {
            return;
        }

        List<Map<String, Object>> batch = new ArrayList<>(Math.min(records.size(), config.batchSize()));
        for (SinkRecord record : records) {
            Map<String, Object> event;
            try {
                event = mapper.toEvent(record);
            } catch (DataException err) {
                if (reporter != null) {
                    reporter.report(record, err);
                    continue;
                }
                throw err;
            }
            if (event == null) {
                continue;
            }
            batch.add(event);
            if (batch.size() >= config.batchSize()) {
                sendBatch(batch);
                batch.clear();
            }
        }

        if (!batch.isEmpty()) {
            sendBatch(batch);
        }
    }

    private void sendBatch(List<Map<String, Object>> events) {
        byte[] payload;
        try {
            payload = MAPPER.writeValueAsBytes(Collections.singletonMap("events", events));
        } catch (IOException err) {
            throw new ConnectException("Failed to serialize Isogi ingest batch", err);
        }

        int maxAttempts = config.maxRetries() + 1;
        long backoffMs = config.retryBackoffMs();
        Exception lastError = null;

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                HttpRequest request = HttpRequest.newBuilder(ingestUri)
                        .timeout(Duration.ofMillis(config.httpTimeoutMs()))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(payload))
                        .build();

                HttpResponse<String> response =
                        httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                int status = response.statusCode();
                if (status >= 200 && status < 300) {
                    return;
                }
                if (status >= 400 && status < 500 && status != 429) {
                    throw new ConnectException(
                            "Isogi rejected batch with HTTP " + status + ": " + response.body());
                }
                lastError = new RetriableException(
                        "Isogi returned HTTP " + status + ": " + response.body());
            } catch (InterruptedException err) {
                Thread.currentThread().interrupt();
                throw new RetriableException("Interrupted while sending batch to Isogi", err);
            } catch (IOException err) {
                lastError = err;
            }

            if (attempt < maxAttempts && backoffMs > 0) {
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException err) {
                    Thread.currentThread().interrupt();
                    throw new RetriableException("Interrupted during retry backoff", err);
                }
                backoffMs *= 2;
            }
        }

        throw new RetriableException(
                "Failed to ingest batch into Isogi after " + maxAttempts + " attempt(s)", lastError);
    }

    @Override
    public void stop() {
        // java.net.http.HttpClient is GC-managed in Java 17.
    }
}

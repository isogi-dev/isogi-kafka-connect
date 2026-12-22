package dev.isogi.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

class IsogiSinkTaskTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void mapsStructMapAndJsonStringRecords() {
        IsogiSinkConnectorConfig cfg = new IsogiSinkConnectorConfig(Map.of(
                "isogi.url", "http://127.0.0.1:8080",
                "isogi.feature.view", "user_transactions_1h",
                "entity.key.field", "user_id",
                "timestamp.field", "ts",
                "value.fields", "amount"));
        IsogiEventMapper mapper = new IsogiEventMapper(cfg);

        // 1. Struct record
        Schema schema = SchemaBuilder.struct()
                .field("user_id", Schema.STRING_SCHEMA)
                .field("ts", Schema.STRING_SCHEMA)
                .field("amount", Schema.FLOAT64_SCHEMA)
                .field("ignored_num", Schema.INT64_SCHEMA)
                .build();
        Struct struct = new Struct(schema)
                .put("user_id", "u1")
                .put("ts", "2026-12-22T12:00:00Z")
                .put("amount", 19.5)
                .put("ignored_num", 99L);
        Map<String, Object> fromStruct =
                mapper.toEvent(new SinkRecord("txns", 0, null, null, schema, struct, 0L));
        assertEquals("user_transactions_1h", fromStruct.get("feature_view"));
        assertEquals("u1", fromStruct.get("entity_key"));
        assertEquals("2026-12-22T12:00:00Z", fromStruct.get("timestamp"));
        assertEquals(Map.of("amount", 19.5), fromStruct.get("values"));

        // 2. JSON String with fallback to Kafka key and record timestamp
        String json = "{\"amount\": 42, \"currency\": \"USD\"}";
        Map<String, Object> fromJson = mapper.toEvent(
                new SinkRecord("txns", 0, Schema.STRING_SCHEMA, "u2", Schema.STRING_SCHEMA, json, 1L, 1797940800000L, null));
        assertEquals("u2", fromJson.get("entity_key"));
        assertEquals(1797940800000L, fromJson.get("timestamp"));
        assertEquals(Map.of("amount", 42.0), fromJson.get("values"));

        // 3. Tombstone record skipped
        assertNull(mapper.toEvent(new SinkRecord("txns", 0, null, "u3", null, null, 2L)));

        // 4. Non-finite double rejected
        assertThrows(
                DataException.class,
                () -> mapper.toEvent(new SinkRecord(
                        "txns", 0, null, "u4", null, Map.of("amount", Double.NaN), 3L, 1000L, null)));
    }

    @Test
    void batchesRecordsAndRetriesTransient503() throws IOException {
        List<JsonNode> receivedBatches = new ArrayList<>();
        AtomicInteger callCount = new AtomicInteger(0);

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/ingest", exchange -> {
            byte[] body = exchange.getRequestBody().readAllBytes();
            int n = callCount.incrementAndGet();
            if (n == 1) {
                // Fail first attempt to exercise retry logic.
                byte[] err = "{\"error\":\"temporary\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(503, err.length);
                exchange.getResponseBody().write(err);
                exchange.close();
                return;
            }
            synchronized (receivedBatches) {
                receivedBatches.add(MAPPER.readTree(body));
            }
            byte[] ok = "{\"accepted\":2}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, ok.length);
            exchange.getResponseBody().write(ok);
            exchange.close();
        });
        server.start();

        try {
            int port = server.getAddress().getPort();
            IsogiSinkTask task = new IsogiSinkTask();
            task.start(Map.of(
                    "isogi.url", "http://127.0.0.1:" + port + "/",
                    "entity.key.field", "user_id",
                    "timestamp.field", "timestamp",
                    "batch.size", "2",
                    "max.retries", "2",
                    "retry.backoff.ms", "10"));

            List<SinkRecord> records = List.of(
                    new SinkRecord("txns", 0, null, null, null, Map.of("user_id", "u1", "timestamp", 1000L, "amount", 10.0), 0L),
                    new SinkRecord("txns", 0, null, null, null, Map.of("user_id", "u1", "timestamp", 2000L, "amount", 20.0), 1L),
                    new SinkRecord("txns", 0, null, null, null, Map.of("user_id", "u2", "timestamp", 3000L, "amount", 30.0), 2L),
                    new SinkRecord("txns", 0, null, null, null, Map.of("user_id", "u2", "timestamp", 4000L, "amount", 40.0), 3L),
                    new SinkRecord("txns", 0, null, null, null, Map.of("user_id", "u3", "timestamp", 5000L, "amount", 50.0), 4L));
            task.put(records);

            assertEquals(4, callCount.get()); // 1 failed 503 + 3 succeeded batches (2, 2, 1)
            assertEquals(3, receivedBatches.size());
            assertEquals(2, receivedBatches.get(0).get("events").size());
            assertEquals(2, receivedBatches.get(1).get("events").size());
            assertEquals(1, receivedBatches.get(2).get("events").size());
            assertEquals("u3", receivedBatches.get(2).get("events").get(0).get("entity_key").asText());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void doesNotRetryClient400Errors() throws IOException {
        AtomicInteger callCount = new AtomicInteger(0);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/ingest", exchange -> {
            callCount.incrementAndGet();
            byte[] err = "{\"error\":\"bad request\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(400, err.length);
            exchange.getResponseBody().write(err);
            exchange.close();
        });
        server.start();

        try {
            IsogiSinkTask task = new IsogiSinkTask();
            task.start(Map.of(
                    "isogi.url", "http://127.0.0.1:" + server.getAddress().getPort(),
                    "max.retries", "3",
                    "retry.backoff.ms", "1"));
            assertThrows(
                    ConnectException.class,
                    () -> task.put(List.of(new SinkRecord(
                            "txns", 0, null, "u1", null, Map.of("amount", 1.0), 0L, 1000L, null))));
            assertTrue(callCount.get() == 1);
        } finally {
            server.stop(0);
        }
    }
}

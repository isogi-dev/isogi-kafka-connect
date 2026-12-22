package dev.isogi.connect;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;

/**
 * Converts a Kafka {@link SinkRecord} (Struct, Map, JSON String, or JSON byte[]) into an
 * Isogi {@code IngestEvent} payload map.
 */
public final class IsogiEventMapper {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    private final IsogiSinkConnectorConfig config;

    public IsogiEventMapper(IsogiSinkConnectorConfig config) {
        this.config = config;
    }

    public Map<String, Object> toEvent(SinkRecord record) {
        Object rawValue = record.value();
        if (rawValue == null) {
            return null; // Tombstone record; skip cleanly.
        }

        Map<String, Object> fields = extractMap(rawValue);

        String entityKey = resolveEntityKey(record, fields);
        if (entityKey == null || entityKey.isBlank()) {
            throw new DataException(
                    "Missing entity key for record at " + record.topic() + "-" + record.kafkaPartition() + "@" + record.kafkaOffset());
        }

        Object timestamp = resolveTimestamp(record, fields);
        if (timestamp == null) {
            throw new DataException(
                    "Missing timestamp for record at " + record.topic() + "-" + record.kafkaPartition() + "@" + record.kafkaOffset());
        }

        Map<String, Double> values = extractNumericValues(fields);

        Map<String, Object> event = new LinkedHashMap<>();
        if (config.featureView() != null) {
            event.put("feature_view", config.featureView());
        }
        event.put("entity_key", entityKey);
        event.put("timestamp", timestamp);
        event.put("values", values);
        return event;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> extractMap(Object rawValue) {
        if (rawValue instanceof Struct struct) {
            Map<String, Object> map = new LinkedHashMap<>();
            for (Field field : struct.schema().fields()) {
                map.put(field.name(), struct.get(field));
            }
            return map;
        }
        if (rawValue instanceof Map<?, ?> rawMap) {
            Map<String, Object> map = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
                if (entry.getKey() != null) {
                    map.put(String.valueOf(entry.getKey()), entry.getValue());
                }
            }
            return map;
        }
        if (rawValue instanceof String jsonStr) {
            return parseJsonObject(jsonStr.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
        if (rawValue instanceof byte[] jsonBytes) {
            return parseJsonObject(jsonBytes);
        }
        throw new DataException("Unsupported record value type: " + rawValue.getClass().getName());
    }

    private Map<String, Object> parseJsonObject(byte[] bytes) {
        try {
            Map<String, Object> parsed = MAPPER.readValue(bytes, MAP_TYPE);
            if (parsed == null) {
                throw new DataException("JSON record decoded to null");
            }
            return parsed;
        } catch (IOException err) {
            throw new DataException("Failed to parse JSON record value", err);
        }
    }

    private String resolveEntityKey(SinkRecord record, Map<String, Object> fields) {
        String keyField = config.entityKeyField();
        if (!keyField.isEmpty()) {
            Object fromValue = fields.get(keyField);
            if (fromValue != null) {
                return String.valueOf(fromValue);
            }
        }
        return record.key() != null ? String.valueOf(record.key()) : null;
    }

    private Object resolveTimestamp(SinkRecord record, Map<String, Object> fields) {
        String tsField = config.timestampField();
        if (!tsField.isEmpty()) {
            Object fromValue = fields.get(tsField);
            if (fromValue instanceof Number num) {
                return num.longValue();
            }
            if (fromValue instanceof String str && !str.isBlank()) {
                return str.trim();
            }
        }
        return record.timestamp();
    }

    private Map<String, Double> extractNumericValues(Map<String, Object> fields) {
        Set<String> allowlist = config.valueFields();
        Map<String, Double> numeric = new LinkedHashMap<>();
        String keyField = config.entityKeyField();
        String tsField = config.timestampField();

        for (Map.Entry<String, Object> entry : fields.entrySet()) {
            String name = entry.getKey();
            if (name.equals(keyField) || name.equals(tsField)) {
                continue;
            }
            if (!allowlist.isEmpty() && !allowlist.contains(name)) {
                continue;
            }
            Object raw = entry.getValue();
            if (raw instanceof Number num) {
                double d = num.doubleValue();
                if (!Double.isFinite(d)) {
                    throw new DataException("Non-finite numeric value for field '" + name + "': " + raw);
                }
                numeric.put(name, d);
            }
        }
        return numeric;
    }
}

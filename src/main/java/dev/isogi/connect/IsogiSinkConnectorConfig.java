package dev.isogi.connect;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

public final class IsogiSinkConnectorConfig extends AbstractConfig {
    public static final String ISOGI_URL_CONFIG = "isogi.url";
    public static final String FEATURE_VIEW_CONFIG = "isogi.feature.view";
    public static final String ENTITY_KEY_FIELD_CONFIG = "entity.key.field";
    public static final String TIMESTAMP_FIELD_CONFIG = "timestamp.field";
    public static final String VALUE_FIELDS_CONFIG = "value.fields";
    public static final String BATCH_SIZE_CONFIG = "batch.size";
    public static final String MAX_RETRIES_CONFIG = "max.retries";
    public static final String RETRY_BACKOFF_MS_CONFIG = "retry.backoff.ms";
    public static final String HTTP_TIMEOUT_MS_CONFIG = "http.timeout.ms";

    public static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(
                    ISOGI_URL_CONFIG,
                    ConfigDef.Type.STRING,
                    ConfigDef.NO_DEFAULT_VALUE,
                    ConfigDef.Importance.HIGH,
                    "Base URL of the Isogi HTTP server (e.g. http://localhost:8080).")
            .define(
                    FEATURE_VIEW_CONFIG,
                    ConfigDef.Type.STRING,
                    "",
                    ConfigDef.Importance.MEDIUM,
                    "Optional target feature_view name. Can be omitted when Isogi serves a single feature view.")
            .define(
                    ENTITY_KEY_FIELD_CONFIG,
                    ConfigDef.Type.STRING,
                    "entity_key",
                    ConfigDef.Importance.HIGH,
                    "Field name in the record value holding the entity key. Falls back to the Kafka record key if absent.")
            .define(
                    TIMESTAMP_FIELD_CONFIG,
                    ConfigDef.Type.STRING,
                    "timestamp",
                    ConfigDef.Importance.HIGH,
                    "Field name holding the event timestamp (RFC3339 string or epoch ms). Falls back to Kafka record timestamp if absent.")
            .define(
                    VALUE_FIELDS_CONFIG,
                    ConfigDef.Type.STRING,
                    "",
                    ConfigDef.Importance.MEDIUM,
                    "Optional comma-separated allowlist of numeric fields to include in event.values. Empty forwards all numeric fields.")
            .define(
                    BATCH_SIZE_CONFIG,
                    ConfigDef.Type.INT,
                    500,
                    ConfigDef.Range.atLeast(1),
                    ConfigDef.Importance.MEDIUM,
                    "Maximum number of events sent per POST /v1/ingest request.")
            .define(
                    MAX_RETRIES_CONFIG,
                    ConfigDef.Type.INT,
                    3,
                    ConfigDef.Range.atLeast(0),
                    ConfigDef.Importance.MEDIUM,
                    "Number of retries on transient 5xx/network errors before raising RetriableException.")
            .define(
                    RETRY_BACKOFF_MS_CONFIG,
                    ConfigDef.Type.LONG,
                    250L,
                    ConfigDef.Range.atLeast(0L),
                    ConfigDef.Importance.LOW,
                    "Initial exponential backoff in milliseconds between retries.")
            .define(
                    HTTP_TIMEOUT_MS_CONFIG,
                    ConfigDef.Type.LONG,
                    10_000L,
                    ConfigDef.Range.atLeast(100L),
                    ConfigDef.Importance.LOW,
                    "HTTP request timeout in milliseconds.");

    private final String ingestUrl;
    private final String featureView;
    private final String entityKeyField;
    private final String timestampField;
    private final Set<String> valueFields;
    private final int batchSize;
    private final int maxRetries;
    private final long retryBackoffMs;
    private final long httpTimeoutMs;

    public IsogiSinkConnectorConfig(Map<String, String> props) {
        super(CONFIG_DEF, props);
        String rawUrl = getString(ISOGI_URL_CONFIG).trim();
        if (rawUrl.isEmpty() || (!rawUrl.startsWith("http://") && !rawUrl.startsWith("https://"))) {
            throw new ConfigException(ISOGI_URL_CONFIG, rawUrl, "must start with http:// or https://");
        }
        String normalized = rawUrl.endsWith("/") ? rawUrl.substring(0, rawUrl.length() - 1) : rawUrl;
        this.ingestUrl = normalized + "/v1/ingest";

        String fv = getString(FEATURE_VIEW_CONFIG).trim();
        this.featureView = fv.isEmpty() ? null : fv;
        this.entityKeyField = getString(ENTITY_KEY_FIELD_CONFIG).trim();
        this.timestampField = getString(TIMESTAMP_FIELD_CONFIG).trim();

        String rawFields = getString(VALUE_FIELDS_CONFIG).trim();
        if (rawFields.isEmpty()) {
            this.valueFields = Collections.emptySet();
        } else {
            this.valueFields = Arrays.stream(rawFields.split(","))
                    .map(String::trim)
                    .filter(s -> !s.isEmpty())
                    .collect(Collectors.toCollection(LinkedHashSet::new));
        }

        this.batchSize = getInt(BATCH_SIZE_CONFIG);
        this.maxRetries = getInt(MAX_RETRIES_CONFIG);
        this.retryBackoffMs = getLong(RETRY_BACKOFF_MS_CONFIG);
        this.httpTimeoutMs = getLong(HTTP_TIMEOUT_MS_CONFIG);
    }

    public String ingestUrl() {
        return ingestUrl;
    }

    public String featureView() {
        return featureView;
    }

    public String entityKeyField() {
        return entityKeyField;
    }

    public String timestampField() {
        return timestampField;
    }

    public Set<String> valueFields() {
        return valueFields;
    }

    public int batchSize() {
        return batchSize;
    }

    public int maxRetries() {
        return maxRetries;
    }

    public long retryBackoffMs() {
        return retryBackoffMs;
    }

    public long httpTimeoutMs() {
        return httpTimeoutMs;
    }
}

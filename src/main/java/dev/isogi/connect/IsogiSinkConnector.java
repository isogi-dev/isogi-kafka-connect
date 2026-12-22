package dev.isogi.connect;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;

public final class IsogiSinkConnector extends SinkConnector {
    public static final String VERSION = "0.1.0-alpha";

    private Map<String, String> configProps;

    @Override
    public String version() {
        return VERSION;
    }

    @Override
    public void start(Map<String, String> props) {
        // Validate configuration eagerly on connector startup.
        new IsogiSinkConnectorConfig(props);
        this.configProps = new HashMap<>(props);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return IsogiSinkTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        List<Map<String, String>> configs = new ArrayList<>(maxTasks);
        for (int i = 0; i < maxTasks; i++) {
            configs.add(new HashMap<>(configProps));
        }
        return configs;
    }

    @Override
    public void stop() {
        // No shared connector resources to close.
    }

    @Override
    public ConfigDef config() {
        return IsogiSinkConnectorConfig.CONFIG_DEF;
    }
}

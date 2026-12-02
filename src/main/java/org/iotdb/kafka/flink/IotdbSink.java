package org.iotdb.kafka.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class IotdbSink extends RichSinkFunction<EventRecord> {
    private static final long serialVersionUID = 1L;
    private final String url;
    private final String username;
    private final String password;
    private final int connectTimeoutMs;
    private final int readTimeoutMs;
    private transient IotdbRestClient client;
    private transient Set<String> databases;
    private transient Map<String, String> schemas;

    public IotdbSink() {
        this(environment("IOTDB_URL", "http://127.0.0.1:18080"),
                environment("IOTDB_USERNAME", null), environment("IOTDB_PASSWORD", null),
                positiveInt("IOTDB_CONNECT_TIMEOUT_MS", 5000), positiveInt("IOTDB_READ_TIMEOUT_MS", 10000));
    }

    IotdbSink(String url, String username, String password, int connectTimeoutMs, int readTimeoutMs) {
        this.url = url;
        this.username = username;
        this.password = password;
        this.connectTimeoutMs = connectTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
    }

    @Override
    public void open(Configuration parameters) {
        client = new IotdbRestClient(url, username, password, connectTimeoutMs, readTimeoutMs);
        databases = new HashSet<>();
        schemas = new HashMap<>();
    }

    @Override
    public void invoke(EventRecord record, Context context) throws Exception {
        if (client == null) {
            throw new IllegalStateException("Sink must be opened before receiving events");
        }
        SqlPlanner.RecordPlan plan = SqlPlanner.plan(record);
        if (!databases.contains(plan.getDatabase())) {
            client.execute(plan.createDatabaseSql(), 501);
            databases.add(plan.getDatabase());
        }
        for (SqlPlanner.PlannedMeasurement measurement : plan.getMeasurements()) {
            String path = plan.getDevice() + "." + measurement.getName();
            String priorType = schemas.get(path);
            if (priorType != null && !priorType.equals(measurement.getType())) {
                throw new IllegalArgumentException("Measurement type changed for " + path);
            }
            if (priorType == null) {
                try {
                    client.execute(plan.createTimeseriesSql(measurement), 503);
                } catch (IOException exception) {
                    throw new IOException("Could not create measurement " + path, exception);
                }
                schemas.put(path, measurement.getType());
            }
        }
        client.execute(plan.insertSql());
    }

    @Override
    public void close() throws Exception {
        try {
            super.close();
        } finally {
            if (databases != null) {
                databases.clear();
            }
            if (schemas != null) {
                schemas.clear();
            }
            client = null;
        }
    }

    private static String environment(String name, String fallback) {
        String value = System.getenv(name);
        if (value == null || value.isEmpty()) {
            value = System.getProperty(name);
        }
        return value == null || value.isEmpty() ? fallback : value;
    }

    private static int positiveInt(String name, int fallback) {
        String value = environment(name, Integer.toString(fallback));
        try {
            int parsed = Integer.parseInt(value);
            if (parsed > 0 && parsed <= 600000) {
                return parsed;
            }
        } catch (NumberFormatException ignored) {
            return fallback;
        }
        return fallback;
    }
}

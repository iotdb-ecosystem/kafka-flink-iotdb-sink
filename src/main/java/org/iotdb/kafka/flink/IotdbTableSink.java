package org.iotdb.kafka.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class IotdbTableSink extends RichSinkFunction<EventRecord> {
    private static final long serialVersionUID = 1L;
    private final String url;
    private final String username;
    private final String password;
    private final int connectTimeoutMs;
    private final int readTimeoutMs;
    private transient IotdbTableRestClient client;
    private transient Set<String> databases;
    private transient Map<String, String> schemas;

    public IotdbTableSink() {
        this(environment("IOTDB_URL", "http://127.0.0.1:18080"),
                environment("IOTDB_USERNAME", null), environment("IOTDB_PASSWORD", null),
                positiveInt("IOTDB_CONNECT_TIMEOUT_MS", 5000), positiveInt("IOTDB_READ_TIMEOUT_MS", 10000));
    }

    IotdbTableSink(String url, String username, String password, int connectTimeoutMs, int readTimeoutMs) {
        this.url = url;
        this.username = username;
        this.password = password;
        this.connectTimeoutMs = connectTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
    }

    @Override
    public void open(Configuration parameters) {
        client = new IotdbTableRestClient(url, username, password, connectTimeoutMs, readTimeoutMs);
        databases = new HashSet<>();
        schemas = new HashMap<>();
    }

    @Override
    public void invoke(EventRecord record, Context context) throws Exception {
        if (client == null) {
            throw new IllegalStateException("Sink must be opened before receiving events");
        }
        TableSqlPlanner.RecordPlan plan = TableSqlPlanner.plan(record);
        if (!databases.contains(plan.getDatabase())) {
            client.nonQuery("", TableSqlPlanner.createDatabaseSql(plan.getDatabase()));
            databases.add(plan.getDatabase());
        }
        String tableKey = plan.getDatabase() + "." + plan.getTable();
        String schema = plan.schemaFingerprint();
        String priorSchema = schemas.get(tableKey);
        if (priorSchema != null && !priorSchema.equals(schema)) {
            throw new IllegalArgumentException("Table schema changed for " + tableKey);
        }
        if (priorSchema == null) {
            try {
                client.nonQuery(plan.getDatabase(), TableSqlPlanner.createTableSql(plan));
            } catch (IOException exception) {
                throw new IOException("Could not create Table model schema for " + tableKey, exception);
            }
            schemas.put(tableKey, schema);
        }
        client.insertTablet(plan);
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

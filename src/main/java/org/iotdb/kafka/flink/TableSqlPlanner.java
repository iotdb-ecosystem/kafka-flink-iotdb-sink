package org.iotdb.kafka.flink;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class TableSqlPlanner {
    private static final ObjectMapper JSON = new ObjectMapper();

    private TableSqlPlanner() {
    }

    public static RecordPlan plan(EventRecord record) {
        SqlPlanner.RecordPlan validated = SqlPlanner.plan(record);
        String[] topicParts = record.getTopic().split("_", 3);
        String table = SqlPlanner.encodeNode(topicParts[2]);
        List<Column> columns = new ArrayList<>();
        List<Object> values = new ArrayList<>();
        Set<String> names = new HashSet<>();

        List<Map.Entry<String, String>> dimensions = new ArrayList<>(record.getDimensions().entrySet());
        dimensions.sort(Comparator.comparing(Map.Entry::getKey));
        for (Map.Entry<String, String> dimension : dimensions) {
            String name = SqlPlanner.encodeNode(dimension.getKey());
            addColumn(columns, values, names, name, "STRING", "TAG", dimension.getValue());
        }

        List<MeasurementValue> measurements = new ArrayList<>();
        List<Measurement> sourceMeasurements = record.getMeasurements();
        List<SqlPlanner.PlannedMeasurement> plannedMeasurements = validated.getMeasurements();
        for (int index = 0; index < sourceMeasurements.size(); index++) {
            Measurement source = sourceMeasurements.get(index);
            SqlPlanner.PlannedMeasurement planned = plannedMeasurements.get(index);
            String type = "TEXT".equals(planned.getType()) ? "STRING" : planned.getType();
            measurements.add(new MeasurementValue(planned.getName(), type,
                    typedValue(source.getValue(), planned.getType())));
        }
        measurements.sort(Comparator.comparing(measurement -> measurement.name));
        for (MeasurementValue measurement : measurements) {
            addColumn(columns, values, names, measurement.name, measurement.type, "FIELD", measurement.value);
        }

        return new RecordPlan(validated.getDatabase(), table, record.getTimestamp(), columns, values);
    }

    private static void addColumn(List<Column> columns, List<Object> values, Set<String> names,
                                  String name, String type, String category, Object value) {
        String normalized = name.toLowerCase(Locale.ROOT);
        if ("time".equals(normalized)) {
            throw new IllegalArgumentException("The time column is reserved");
        }
        if (!names.add(normalized)) {
            throw new IllegalArgumentException("Duplicate Table column " + name);
        }
        columns.add(new Column(name, type, category));
        values.add(value);
    }

    private static Object typedValue(String value, String type) {
        if (value == null) {
            return null;
        }
        switch (type) {
            case "INT32":
                return new BigDecimal(value.trim()).intValueExact();
            case "INT64":
                return new BigDecimal(value.trim()).longValueExact();
            case "FLOAT":
                return Float.valueOf(value.trim());
            case "DOUBLE":
                return Double.valueOf(value.trim());
            case "BOOLEAN":
                return Boolean.valueOf(value.trim());
            case "TEXT":
                return value;
            default:
                throw new IllegalArgumentException("Unsupported data type " + type);
        }
    }

    public static String createDatabaseSql(String database) {
        return "CREATE DATABASE IF NOT EXISTS \"" + database + "\"";
    }

    public static String createTableSql(RecordPlan plan) {
        StringBuilder sql = new StringBuilder("CREATE TABLE IF NOT EXISTS \"").append(plan.table).append("\" (");
        for (int index = 0; index < plan.columns.size(); index++) {
            if (index > 0) {
                sql.append(", ");
            }
            Column column = plan.columns.get(index);
            sql.append('\"').append(column.name).append("\" ").append(column.type).append(' ').append(column.category);
        }
        return sql.append(')').toString();
    }

    private static final class MeasurementValue {
        private final String name;
        private final String type;
        private final Object value;

        private MeasurementValue(String name, String type, Object value) {
            this.name = name;
            this.type = type;
            this.value = value;
        }
    }

    public static final class Column {
        private final String name;
        private final String type;
        private final String category;

        private Column(String name, String type, String category) {
            this.name = name;
            this.type = type;
            this.category = category;
        }
    }

    public static final class RecordPlan {
        private final String database;
        private final String table;
        private final long timestamp;
        private final List<Column> columns;
        private final List<Object> values;

        private RecordPlan(String database, String table, long timestamp, List<Column> columns, List<Object> values) {
            this.database = database;
            this.table = table;
            this.timestamp = timestamp;
            this.columns = Collections.unmodifiableList(new ArrayList<>(columns));
            this.values = Collections.unmodifiableList(new ArrayList<>(values));
        }

        public String getDatabase() {
            return database;
        }

        public String getTable() {
            return table;
        }

        public String schemaFingerprint() {
            StringBuilder schema = new StringBuilder();
            for (Column column : columns) {
                if (schema.length() > 0) {
                    schema.append('|');
                }
                schema.append(column.name.toLowerCase(Locale.ROOT)).append(':')
                        .append(column.type).append(':').append(column.category);
            }
            return schema.toString();
        }

        public ObjectNode tabletRequest() {
            ObjectNode request = JSON.createObjectNode();
            request.put("database", database);
            request.put("table", table);
            ArrayNode names = request.putArray("column_names");
            ArrayNode types = request.putArray("data_types");
            ArrayNode categories = request.putArray("column_categories");
            for (Column column : columns) {
                names.add(column.name);
                types.add(column.type);
                categories.add(column.category);
            }
            request.putArray("timestamps").add(timestamp);
            ArrayNode row = request.putArray("values").addArray();
            for (Object value : values) {
                if (value == null) {
                    row.addNull();
                } else if (value instanceof Boolean) {
                    row.add((Boolean) value);
                } else if (value instanceof Integer) {
                    row.add((Integer) value);
                } else if (value instanceof Long) {
                    row.add((Long) value);
                } else if (value instanceof Float) {
                    row.add((Float) value);
                } else if (value instanceof Double) {
                    row.add((Double) value);
                } else {
                    row.add(value.toString());
                }
            }
            return request;
        }
    }
}

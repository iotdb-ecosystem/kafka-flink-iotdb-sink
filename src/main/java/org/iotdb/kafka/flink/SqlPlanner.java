package org.iotdb.kafka.flink;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class SqlPlanner {
    private static final int MAX_NODE_LENGTH = 128;

    private SqlPlanner() {
    }

    public static RecordPlan plan(EventRecord record) {
        if (record == null || record.getTimestamp() == null) {
            throw new IllegalArgumentException("Event and timestamp are required");
        }
        String[] topicParts = record.getTopic() == null ? new String[0] : record.getTopic().split("_", 3);
        if (topicParts.length != 3 || !"sink".equals(topicParts[0])
                || topicParts[1].isEmpty() || topicParts[2].isEmpty()) {
            throw new IllegalArgumentException("Kafka topic must use sink_<database>_<table> format");
        }

        String database = encodeNode(topicParts[1]);
        String device = "root." + database + "." + encodeNode(topicParts[2]);
        Map<String, String> dimensions = record.getDimensions();
        if (dimensions == null || dimensions.isEmpty()) {
            throw new IllegalArgumentException("At least one device dimension is required");
        }
        List<Map.Entry<String, String>> orderedDimensions = new ArrayList<>(dimensions.entrySet());
        orderedDimensions.sort(Comparator.comparing(Map.Entry::getKey));
        for (Map.Entry<String, String> dimension : orderedDimensions) {
            if (dimension.getValue() == null) {
                throw new IllegalArgumentException("Device dimension values cannot be null");
            }
            device += "." + encodeNode(dimension.getKey()) + "_" + encodeNode(dimension.getValue());
        }

        List<Measurement> measurements = record.getMeasurements();
        if (measurements == null || measurements.isEmpty()) {
            throw new IllegalArgumentException("At least one measurement is required");
        }
        List<PlannedMeasurement> planned = new ArrayList<>(measurements.size());
        Set<String> names = new HashSet<>();
        for (Measurement measurement : measurements) {
            if (measurement == null || measurement.getName() == null || measurement.getName().trim().isEmpty()) {
                throw new IllegalArgumentException("Measurement names cannot be empty");
            }
            String name = encodeNode(measurement.getName());
            if (!names.add(name)) {
                throw new IllegalArgumentException("Duplicate measurement name " + measurement.getName());
            }
            String type = normalizeType(measurement.getType());
            planned.add(new PlannedMeasurement(name, type, encodeValue(measurement.getValue(), type)));
        }
        return new RecordPlan(database, device, record.getTimestamp(), planned);
    }

    static String encodeNode(String value) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException("Path nodes cannot be empty");
        }
        StringBuilder encoded = new StringBuilder();
        for (int offset = 0; offset < value.length();) {
            int codePoint = value.codePointAt(offset);
            offset += Character.charCount(codePoint);
            if (codePoint >= 'a' && codePoint <= 'z' || codePoint >= 'A' && codePoint <= 'Z'
                    || codePoint >= '0' && codePoint <= '9') {
                encoded.appendCodePoint(codePoint);
            } else if (codePoint <= 0xffff) {
                encoded.append(String.format("_x%04X_", codePoint));
            } else {
                encoded.append(String.format("_u%06X_", codePoint));
            }
        }
        if (encoded.length() > MAX_NODE_LENGTH) {
            String suffix = "_" + shortHash(value);
            encoded.setLength(MAX_NODE_LENGTH - suffix.length());
            encoded.append(suffix);
        }
        if (encoded.charAt(0) >= '0' && encoded.charAt(0) <= '9') {
            encoded.insert(0, "n_");
        }
        return encoded.toString();
    }

    private static String shortHash(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder hash = new StringBuilder(16);
            for (int index = 0; index < 8; index++) {
                hash.append(String.format("%02x", digest[index]));
            }
            return hash.toString();
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private static String normalizeType(String value) {
        if (value == null) {
            throw new IllegalArgumentException("Measurement type is required");
        }
        switch (value.trim().toUpperCase(Locale.ROOT)) {
            case "TINYINT":
            case "SMALLINT":
            case "INT":
            case "INTEGER":
            case "INT32":
                return "INT32";
            case "BIGINT":
            case "LONG":
            case "INT64":
                return "INT64";
            case "FLOAT":
                return "FLOAT";
            case "DOUBLE":
                return "DOUBLE";
            case "BOOL":
            case "BOOLEAN":
                return "BOOLEAN";
            case "NCHAR":
            case "BINARY":
            case "VARCHAR":
            case "TEXT":
            case "STRING":
                return "TEXT";
            default:
                throw new IllegalArgumentException("Unsupported measurement type " + value);
        }
    }

    private static String encoding(String type) {
        switch (type) {
            case "INT32":
            case "INT64":
            case "BOOLEAN":
                return "RLE";
            case "FLOAT":
            case "DOUBLE":
                return "GORILLA";
            case "TEXT":
                return "PLAIN";
            default:
                throw new IllegalArgumentException("Unsupported data type " + type);
        }
    }

    private static String encodeValue(String value, String type) {
        if (value == null) {
            return "NULL";
        }
        switch (type) {
            case "INT32":
                try {
                    return Integer.toString(new BigDecimal(value.trim()).intValueExact());
                } catch (ArithmeticException | NumberFormatException exception) {
                    throw new IllegalArgumentException("Invalid INT32 measurement value", exception);
                }
            case "INT64":
                try {
                    return Long.toString(new BigDecimal(value.trim()).longValueExact());
                } catch (ArithmeticException | NumberFormatException exception) {
                    throw new IllegalArgumentException("Invalid INT64 measurement value", exception);
                }
            case "FLOAT":
                try {
                    float parsed = Float.parseFloat(value.trim());
                    if (!Float.isFinite(parsed)) {
                        throw new NumberFormatException("non-finite value");
                    }
                    return Float.toString(parsed);
                } catch (NumberFormatException exception) {
                    throw new IllegalArgumentException("Invalid FLOAT measurement value", exception);
                }
            case "DOUBLE":
                try {
                    double parsed = Double.parseDouble(value.trim());
                    if (!Double.isFinite(parsed)) {
                        throw new NumberFormatException("non-finite value");
                    }
                    return Double.toString(parsed);
                } catch (NumberFormatException exception) {
                    throw new IllegalArgumentException("Invalid DOUBLE measurement value", exception);
                }
            case "BOOLEAN":
                if ("true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value)) {
                    return value.toLowerCase(Locale.ROOT);
                }
                throw new IllegalArgumentException("Invalid BOOLEAN measurement value");
            case "TEXT":
                return "'" + value.replace("\\", "\\\\").replace("'", "\\'")
                        .replace("\r", "\\r").replace("\n", "\\n") + "'";
            default:
                throw new IllegalArgumentException("Unsupported data type " + type);
        }
    }

    public static final class PlannedMeasurement {
        private final String name;
        private final String type;
        private final String value;

        private PlannedMeasurement(String name, String type, String value) {
            this.name = name;
            this.type = type;
            this.value = value;
        }

        public String getName() {
            return name;
        }

        public String getType() {
            return type;
        }

        public String getValue() {
            return value;
        }
    }

    public static final class RecordPlan {
        private final String database;
        private final String device;
        private final long timestamp;
        private final List<PlannedMeasurement> measurements;

        private RecordPlan(String database, String device, long timestamp, List<PlannedMeasurement> measurements) {
            this.database = database;
            this.device = device;
            this.timestamp = timestamp;
            this.measurements = measurements;
        }

        public String getDatabase() {
            return database;
        }

        public String getDevice() {
            return device;
        }

        public List<PlannedMeasurement> getMeasurements() {
            return measurements;
        }

        public String createDatabaseSql() {
            return "CREATE DATABASE root." + database;
        }

        public String createTimeseriesSql(PlannedMeasurement measurement) {
            return "CREATE TIMESERIES " + device + "." + measurement.name
                    + " WITH DATATYPE=" + measurement.type + ", ENCODING=" + encoding(measurement.type);
        }

        public String insertSql() {
            StringBuilder columns = new StringBuilder("timestamp");
            StringBuilder values = new StringBuilder(Long.toString(timestamp));
            for (PlannedMeasurement measurement : measurements) {
                columns.append(',').append(measurement.name);
                values.append(',').append(measurement.value);
            }
            return "INSERT INTO " + device + "(" + columns + ") VALUES (" + values + ")";
        }
    }
}

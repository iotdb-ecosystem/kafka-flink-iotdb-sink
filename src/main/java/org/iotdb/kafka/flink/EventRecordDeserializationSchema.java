package org.iotdb.kafka.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public class EventRecordDeserializationSchema implements KafkaRecordDeserializationSchema<EventRecord> {
    private static final long serialVersionUID = 1L;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<EventRecord> collector) throws IOException {
        if (record.value() == null) {
            throw new IOException("Kafka event value cannot be null");
        }
        JsonNode root = MAPPER.readTree(record.value());
        if (root == null || !root.isObject()) {
            throw new IOException("Kafka event must be a JSON object");
        }
        JsonNode timestamp = root.get("timestamp");
        if (timestamp == null || !timestamp.canConvertToLong()) {
            throw new IOException("Kafka event requires an integer timestamp");
        }

        Map<String, String> dimensions = parseDimensions(root.get("dimensions"));
        List<Measurement> measurements = parseMeasurements(root.get("measurements"));
        collector.collect(new EventRecord(record.topic(), timestamp.longValue(), dimensions, measurements));
    }

    @Override
    public TypeInformation<EventRecord> getProducedType() {
        return TypeInformation.of(EventRecord.class);
    }

    private static Map<String, String> parseDimensions(JsonNode node) throws IOException {
        Map<String, String> dimensions = new LinkedHashMap<>();
        if (node == null || !node.isObject()) {
            throw new IOException("Kafka event requires a dimensions object");
        }
        Iterator<Map.Entry<String, JsonNode>> entries = node.fields();
        while (entries.hasNext()) {
            Map.Entry<String, JsonNode> entry = entries.next();
            if (!entry.getValue().isValueNode() || entry.getValue().isNull()) {
                throw new IOException("Kafka event dimensions must be scalar values");
            }
            dimensions.put(entry.getKey(), entry.getValue().asText());
        }
        return dimensions;
    }

    private static List<Measurement> parseMeasurements(JsonNode node) throws IOException {
        if (node == null || !node.isArray()) {
            throw new IOException("Kafka event requires a measurements array");
        }
        List<Measurement> measurements = new ArrayList<>();
        for (JsonNode item : node) {
            if (!item.isObject()) {
                throw new IOException("Each measurement must be a JSON object");
            }
            String name = requiredText(item, "name");
            String type = requiredText(item, "type");
            JsonNode valueNode = item.get("value");
            if (valueNode == null || !(valueNode.isValueNode() || valueNode.isNull())) {
                throw new IOException("Each measurement requires a scalar value field");
            }
            String value = valueNode.isNull() ? null : valueNode.asText();
            measurements.add(new Measurement(name, type, value));
        }
        return measurements;
    }

    private static String requiredText(JsonNode item, String field) throws IOException {
        JsonNode value = item.get(field);
        if (value == null || !value.isValueNode() || value.isNull() || value.asText().trim().isEmpty()) {
            throw new IOException("Each measurement requires a non-empty " + field);
        }
        return value.asText();
    }
}

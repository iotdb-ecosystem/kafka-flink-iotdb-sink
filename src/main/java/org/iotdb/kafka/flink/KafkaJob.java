package org.iotdb.kafka.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class KafkaJob {
    private KafkaJob() {
    }

    public static void main(String[] args) throws Exception {
        String bootstrapServers = requiredEnvironment("KAFKA_BOOTSTRAP_SERVERS");
        String topic = requiredEnvironment("KAFKA_TOPIC");
        String groupId = requiredEnvironment("KAFKA_GROUP_ID");
        int parallelism = positiveInt(environment("SINK_PARALLELISM", "1"));

        KafkaSource<EventRecord> source = KafkaSource.<EventRecord>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new EventRecordDeserializationSchema())
                .build();

        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
        String model = environment("IOTDB_MODEL", "tree");
        if ("tree".equalsIgnoreCase(model)) {
            environment.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source")
                    .addSink(new IotdbSink())
                    .setParallelism(parallelism);
        } else if ("table".equalsIgnoreCase(model)) {
            environment.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source")
                    .addSink(new IotdbTableSink())
                    .setParallelism(parallelism);
        } else {
            throw new IllegalArgumentException("IOTDB_MODEL must be tree or table");
        }
        environment.execute("Kafka to IoTDB sink");
    }

    private static String requiredEnvironment(String name) {
        String value = environment(name, null);
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException("Required setting is missing: " + name);
        }
        return value;
    }

    private static String environment(String name, String fallback) {
        String value = System.getenv(name);
        if (value == null || value.isEmpty()) {
            value = System.getProperty(name);
        }
        return value == null || value.isEmpty() ? fallback : value;
    }

    private static int positiveInt(String value) {
        try {
            int parsed = Integer.parseInt(value);
            if (parsed > 0 && parsed <= 256) {
                return parsed;
            }
        } catch (NumberFormatException ignored) {
            return 1;
        }
        return 1;
    }
}

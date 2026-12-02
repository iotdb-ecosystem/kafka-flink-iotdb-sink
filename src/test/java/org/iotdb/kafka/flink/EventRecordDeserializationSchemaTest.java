package org.iotdb.kafka.flink;

import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

public class EventRecordDeserializationSchemaTest {
    @Test
    public void mapsEventPayloadAndTopicIntoARecord() throws Exception {
        String json = "{\"timestamp\":1712725213155,\"dimensions\":{\"site\":\"west\",\"active\":true},"
                + "\"measurements\":[{\"name\":\"temperature\",\"type\":\"DOUBLE\",\"value\":21.5},"
                + "{\"name\":\"label\",\"type\":\"TEXT\",\"value\":null}]}";
        ConsumerRecord<byte[], byte[]> input = new ConsumerRecord<>("sink_telemetry_events", 0, 1L,
                null, json.getBytes(StandardCharsets.UTF_8));
        List<EventRecord> collected = new ArrayList<>();

        new EventRecordDeserializationSchema().deserialize(input, new Collector<EventRecord>() {
            @Override
            public void collect(EventRecord record) {
                collected.add(record);
            }

            @Override
            public void close() {
            }
        });

        assertEquals(1, collected.size());
        assertEquals("sink_telemetry_events", collected.get(0).getTopic());
        assertEquals(Long.valueOf(1712725213155L), collected.get(0).getTimestamp());
        assertEquals("true", collected.get(0).getDimensions().get("active"));
        assertEquals("21.5", collected.get(0).getMeasurements().get(0).getValue());
        assertNull(collected.get(0).getMeasurements().get(1).getValue());
    }

    @Test
    public void rejectsInvalidEventPayloads() {
        EventRecordDeserializationSchema schema = new EventRecordDeserializationSchema();
        ConsumerRecord<byte[], byte[]> invalid = new ConsumerRecord<>("sink_telemetry_events", 0, 1L,
                null, "{\"timestamp\":\"not-a-number\"}".getBytes(StandardCharsets.UTF_8));
        assertThrows(IOException.class, () -> schema.deserialize(invalid, new Collector<EventRecord>() {
            @Override
            public void collect(EventRecord record) {
            }

            @Override
            public void close() {
            }
        }));

        ConsumerRecord<byte[], byte[]> nestedValue = new ConsumerRecord<>("sink_telemetry_events", 0, 2L,
                null, ("{\"timestamp\":1,\"dimensions\":{\"site\":\"west\"},"
                + "\"measurements\":[{\"name\":\"payload\",\"type\":\"TEXT\",\"value\":{}}]}")
                .getBytes(StandardCharsets.UTF_8));
        assertThrows(IOException.class, () -> schema.deserialize(nestedValue, new Collector<EventRecord>() {
            @Override
            public void collect(EventRecord record) {
            }

            @Override
            public void close() {
            }
        }));
    }
}

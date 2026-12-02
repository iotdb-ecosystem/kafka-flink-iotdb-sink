package org.iotdb.kafka.flink;

import java.util.List;
import java.util.Map;

public class EventRecord {
    private String topic;
    private Long timestamp;
    private Map<String, String> dimensions;
    private List<Measurement> measurements;

    public EventRecord() {
    }

    public EventRecord(String topic, Long timestamp, Map<String, String> dimensions, List<Measurement> measurements) {
        this.topic = topic;
        this.timestamp = timestamp;
        this.dimensions = dimensions;
        this.measurements = measurements;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public Long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Long timestamp) {
        this.timestamp = timestamp;
    }

    public Map<String, String> getDimensions() {
        return dimensions;
    }

    public void setDimensions(Map<String, String> dimensions) {
        this.dimensions = dimensions;
    }

    public List<Measurement> getMeasurements() {
        return measurements;
    }

    public void setMeasurements(List<Measurement> measurements) {
        this.measurements = measurements;
    }
}

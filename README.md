# Kafka Flink Sink

A small Flink job that consumes JSON events from Kafka and writes measurements through the Tree REST API.

## Requirements

- Java 8 or newer
- Maven 3.8 or newer
- A Kafka cluster and a server with the Tree REST service enabled

## Build and test

```sh
mvn test
mvn package
```

The streaming runtime is provided by the Flink cluster. Copy runtime dependencies with `mvn dependency:copy-dependencies -DincludeScope=runtime`, then add the contents of `target/dependency` and the built job jar to the cluster library directory when the Kafka connector is not already installed.

## Event format

Set `KAFKA_TOPIC` to a topic named `sink_<database>_<table>`. Each message is a UTF-8 JSON object with an epoch-millisecond timestamp, at least one device dimension, and one or more measurements:

```json
{
  "timestamp": 1712725213155,
  "dimensions": {
    "site": "west",
    "unit": "pump-7"
  },
  "measurements": [
    {"name": "temperature", "type": "DOUBLE", "value": 21.5},
    {"name": "state", "type": "BOOLEAN", "value": true},
    {"name": "label", "type": "TEXT", "value": "nominal"}
  ]
}
```

Supported measurement types are `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `BOOLEAN`, and `TEXT`; common integer, boolean, and string aliases are normalized. A `null` value is written as SQL `NULL`.

The topic database and table, dimensions, and measurement names become encoded path nodes under `root`. Text values are escaped before SQL generation. Timestamps and numeric values are validated before a request is sent.

## Configuration

Copy `src/main/resources/sink.env.example` into the runtime environment and set:

- `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, and `KAFKA_GROUP_ID`
- `IOTDB_URL`, `IOTDB_USERNAME`, and `IOTDB_PASSWORD`
- Optional `IOTDB_CONNECT_TIMEOUT_MS`, `IOTDB_READ_TIMEOUT_MS`, and `SINK_PARALLELISM`

Settings can also be supplied as Java system properties with the same names. Keep credentials outside source control and use HTTPS outside trusted networks.

Run the job with the artifact on a Flink cluster's classpath and `org.iotdb.kafka.flink.KafkaJob` as the entry point.

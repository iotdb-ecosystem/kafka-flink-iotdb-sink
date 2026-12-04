# Kafka to IoTDB Flink Sink

English | [中文](README_ZH.md)

A Flink streaming job that reads JSON events from Kafka and writes to either IoTDB Tree or Table model through the corresponding REST API.

[![CI](https://github.com/iotdb-ecosystem/kafka-flink-iotdb-sink/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/iotdb-ecosystem/kafka-flink-iotdb-sink/actions/workflows/ci.yml)

## What it does

- Reads one Kafka topic whose name follows `sink_<database>_<table>`; each message is a JSON event with `timestamp` (epoch milliseconds), `dimensions` and `measurements`.
- Selects a model with `IOTDB_MODEL` (default `tree`). Tree mode builds one `INSERT INTO root.<database>.<table>.<dimension>...` statement per event and posts it to `/rest/v1/nonQuery`.
- Table mode maps dimensions to TAG columns and measurements to FIELD columns, creates the database/table schema once per sink instance, and sends rows through `/rest/table/v1/insertTablet`.
- Validates timestamps and numeric values before sending, and writes `null` measurements as SQL `NULL`.
- Consumes with a Flink `KafkaSource` starting from the earliest offset and writes through a `RichSinkFunction` that authenticates with HTTP Basic.

## Compatibility

| IoTDB version | Data model | Protocol | JDK |
|---|---|---|---|
| 2.x | Tree and Table | HTTP REST v1 and Table v1 (`/rest/v1/nonQuery`, `/rest/table/v1/nonQuery`, `/rest/table/v1/insertTablet`) | Java 8 or newer |

- Flink 1.16.3: `flink-streaming-java` is `provided` and `flink-connector-kafka` is bundled; Jackson 2.17.3.
- The job speaks REST only; it uses neither the IoTDB session API nor a JDBC driver. IoTDB also ships its own Flink connector, so this repository is a self-contained example job.

## Build

Prerequisites: a JDK 8 or newer and Maven 3.8 or newer. CI builds with Temurin 8.

```sh
git clone https://github.com/iotdb-ecosystem/kafka-flink-iotdb-sink.git
cd kafka-flink-iotdb-sink
mvn -B -ntp verify
```

The build produces `target/kafka-flink-sink-1.0.0.jar`; the Flink runtime itself comes from the cluster.

## Test

```sh
mvn -B -ntp verify
```

Thirteen unit tests cover JSON parsing, Tree and Table planning, and both HTTP paths against local servers; no Kafka cluster and no IoTDB instance are needed, and this is exactly the command CI runs.

## Configuration

Settings are read from the environment or from Java system properties of the same name.

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | required | Kafka bootstrap servers |
| `KAFKA_TOPIC` | required | Topic in `sink_<database>_<table>` form |
| `KAFKA_GROUP_ID` | required | Consumer group |
| `IOTDB_URL` | required | IoTDB REST base URL |
| `IOTDB_USERNAME`, `IOTDB_PASSWORD` | required | Basic-auth credentials |
| `IOTDB_MODEL` | `tree` | `tree` or `table` |
| `IOTDB_CONNECT_TIMEOUT_MS` | `5000` | HTTP connect timeout |
| `IOTDB_READ_TIMEOUT_MS` | `10000` | HTTP read timeout |
| `SINK_PARALLELISM` | `1` | Sink parallelism, 1-256 |

```json
{
  "timestamp": 1712725213155,
  "dimensions": {"site": "west", "unit": "pump-7"},
  "measurements": [
    {"name": "temperature", "type": "DOUBLE", "value": 21.5},
    {"name": "state", "type": "BOOLEAN", "value": true}
  ]
}
```

Measurement types are `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `BOOLEAN` and `TEXT`; common aliases for integers, booleans and strings are normalised.

For Table mode, set `IOTDB_MODEL=table`. The topic remains `sink_<database>_<table>`; event dimensions become TAG columns and measurements become FIELD columns. Table schemas are created automatically the first time each sink instance sees a database/table pair.

## Usage

```sh
mvn -B -ntp verify
mvn -q dependency:copy-dependencies -DincludeScope=runtime
flink run -c org.iotdb.kafka.flink.KafkaJob target/kafka-flink-sink-1.0.0.jar
```

Copy `target/dependency` and the job jar to the cluster library directory when the Kafka connector is not installed on the cluster.

## Project status

Upstream candidate. Intended for `examples/` in apache/iotdb-extras; maintainers of apache/iotdb-extras are welcome to adopt this code — open an issue and we will transfer or co-maintain it.

## License

Apache-2.0. See [LICENSE](LICENSE).


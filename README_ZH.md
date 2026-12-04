# IoTDB 的 Kafka Flink Sink

[English](README.md) | 中文

一个 Flink 流作业，从 Kafka 读取 JSON 事件，并通过对应的 REST API 将数据写入 IoTDB Tree 或 Table 模型。

[![CI](https://github.com/iotdb-ecosystem/kafka-flink-iotdb-sink/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/iotdb-ecosystem/kafka-flink-iotdb-sink/actions/workflows/ci.yml)

## 功能说明

- 读取一个 topic，其名称遵循 `sink_<database>_<table>`；每条消息是一个 JSON 事件，包含 `timestamp`（毫秒时间戳）、`dimensions` 与 `measurements`。
- 通过 `IOTDB_MODEL` 选择模型（默认为 `tree`）。Tree 模式为每个事件生成一条 `INSERT INTO root.<database>.<table>.<dimension>...` 语句并 POST 到 `/rest/v1/nonQuery`。
- Table 模式把 dimensions 映射为 TAG 列、measurements 映射为 FIELD 列；每个 sink 实例首次遇到 database/table 时创建 schema，并通过 `/rest/table/v1/insertTablet` 批量写入。
- 发送前校验时间戳与数值，`null` 测点写成 SQL `NULL`。
- 使用 Flink `KafkaSource`（从最早位点开始）消费，并通过一个带 HTTP Basic 认证的 `RichSinkFunction` 写入。

## 兼容性

| IoTDB 版本 | 数据模型 | 协议 | JDK |
|---|---|---|---|
| 2.x | Tree 与 Table | HTTP REST v1 与 Table v1（`/rest/v1/nonQuery`、`/rest/table/v1/nonQuery`、`/rest/table/v1/insertTablet`） | Java 8 及以上 |

- Flink 1.16.3：`flink-streaming-java` 为 `provided`，`flink-connector-kafka` 随作业打包；Jackson 2.17.3。
- 作业只使用 REST 接口，不使用 IoTDB session API 或 JDBC 驱动。IoTDB 自身也提供 Flink 连接器，因此本仓库是一个自包含的示例作业。

## 构建

前置条件：JDK 8 及以上、Maven 3.8 及以上。CI 使用 Temurin 8 构建。

```sh
git clone https://github.com/iotdb-ecosystem/kafka-flink-iotdb-sink.git
cd kafka-flink-iotdb-sink
mvn -B -ntp verify
```

构建产出 `target/kafka-flink-sink-1.0.0.jar`；Flink 运行时由集群提供。

## 测试

```sh
mvn -B -ntp verify
```

13 个单元测试覆盖 JSON 解析、Tree 与 Table 规划以及本地 HTTP 写入路径；不需要 Kafka 集群，也不需要 IoTDB 实例，这正是 CI 执行的命令。

## 配置

配置项从环境变量或同名 Java 系统属性读取。

| 环境变量 | 默认值 | 含义 |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | 必填 | Kafka bootstrap 服务器 |
| `KAFKA_TOPIC` | 必填 | `sink_<database>_<table>` 形式的 topic |
| `KAFKA_GROUP_ID` | 必填 | 消费者组 |
| `IOTDB_URL` | 必填 | IoTDB REST 基础 URL |
| `IOTDB_USERNAME`、`IOTDB_PASSWORD` | 必填 | Basic 认证凭据 |
| `IOTDB_MODEL` | `tree` | `tree` 或 `table` |
| `IOTDB_CONNECT_TIMEOUT_MS` | `5000` | HTTP 连接超时 |
| `IOTDB_READ_TIMEOUT_MS` | `10000` | HTTP 读取超时 |
| `SINK_PARALLELISM` | `1` | Sink 并行度，1-256 |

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

测点类型支持 `INT32`、`INT64`、`FLOAT`、`DOUBLE`、`BOOLEAN` 与 `TEXT`；整数、布尔和字符串的常见别名会被归一化。

Table 模式请设置 `IOTDB_MODEL=table`。topic 仍使用 `sink_<database>_<table>` 格式；事件的 dimensions 映射为 TAG 列，measurements 映射为 FIELD 列。每个 sink 实例首次处理 database/table 组合时会自动创建 schema。

## 使用

```sh
mvn -B -ntp verify
mvn -q dependency:copy-dependencies -DincludeScope=runtime
flink run -c org.iotdb.kafka.flink.KafkaJob target/kafka-flink-sink-1.0.0.jar
```

如果集群上没有安装 Kafka 连接器，请把 `target/dependency` 与作业 jar 一起复制到集群的库目录。

## 项目状态

上游候选项目。计划进入 apache/iotdb-extras 的 `examples/` 目录；apache/iotdb-extras 的维护者欢迎接收本代码——请提交 issue，我们会转移代码或共同维护。

## 许可证

Apache-2.0，详见 [LICENSE](LICENSE)。


# 大数据 Demo 项目 - 用例缺口分析

基于当前项目结构和 README/INTERVIEW_GUIDE，对**已覆盖**与**建议补充**的大数据 case 做对比与优先级建议。

---

## 一、已覆盖的模块与场景（现状）

| 领域 | 模块 | 已覆盖的 Case | 说明 |
|------|------|----------------|------|
| **计算引擎** | Spark | 批处理、高级批处理、流处理、Delta 输出、生产级批/流、优化示例、配置管理 | 较完整 |
| **计算引擎** | Flink | 批处理、流处理、生产级批/流、容错、性能优化、Kafka 读写 | 较完整 |
| **存储** | HBase | 基础 CRUD（建表、Put、Get、Scan） | 仅基础 |
| **数据湖** | Hudi | Spark 写/读/增量查询，Flink SQL 写 Hudi | 覆盖主流程 |
| **数据同步** | Flink CDC | MySQL/PostgreSQL CDC、多表关联、同步到 Kafka/Hudi | 场景丰富 |
| **数据同步** | DataX | MySQL/PostgreSQL → HDFS/HBase、增量同步、动态配置生成 | 批同步完整 |
| **消息队列** | Kafka | 仅在 Flink/Spark/Flink CDC 中作为 Sink/Source 使用 | 无独立模块 |

---

## 二、建议补充的 Case（按优先级）

### 高优先级：补齐常见技术栈与面试高频点

| 序号 | 缺失 Case | 说明 | 建议形式 |
|------|-----------|------|----------|
| 1 | **Kafka 独立模块** | README 已提到“如 Kafka”；当前只有“被集成”用法，缺少生产者/消费者/事务/Exactly-Once 等独立演示 | 新增 `kafka-example`：Producer、Consumer、事务消息、与 Flink/Spark 的端到端作业 |
| 2 | **Elasticsearch** | README 已提到；检索与数据分析场景常用 | 新增 `elasticsearch-example`：索引与映射、Spark/Flink 写入 ES、简单检索/聚合 |
| 3 | **HBase 进阶** | 当前仅 BasicOperations，面试常问二级索引、协处理器、Phoenix、与 Spark/Flink 集成 | 在 `hbase-example` 内增加：HBase + Spark 读写、HBase + Flink 维表 join、Phoenix 或二级索引示例（可选） |
| 4 | **Hive** | 数仓元数据与离线查询标配，项目未单独体现 | 新增 `hive-example` 或在 Spark 中增加：Spark 读/写 Hive 表、分区表、外部表 |

### 中优先级：完善数据链路与 OLAP/检索

| 序号 | 缺失 Case | 说明 | 建议形式 |
|------|-----------|------|----------|
| 5 | **OLAP 引擎** | 即席查询/报表场景 | 新增 `clickhouse-example` 或 `doris-example`：批量导入、实时写入、简单 SQL 查询 |
| 6 | **Redis 维表/缓存** | Flink/Spark 中维表 join、缓存热点数据 | 在 `flink-example` 或新建 `redis-example`：Flink DataStream 维表 join Redis |
| 7 | **调度与编排** | 文档提到 Airflow/DolphinScheduler，但无示例 | 新增 `scheduler-example`：DAG 触发 Spark/Flink/DataX 作业，依赖与重试 |
| 8 | **端到端实时链路** | “Kafka → Flink/Spark 处理 → 多种 Sink”的完整作业 | 在现有 Flink/Spark 中增加独立 Main：Kafka 读 → 窗口/聚合 → Kafka/ES/HBase 写 |

### 低优先级：扩展深度与数据治理

| 序号 | 缺失 Case | 说明 | 建议形式 |
|------|-----------|------|----------|
| 9 | **数据质量/血缘** | 数据治理、一致性校验 | 可选：Great Expectations、Apache Griffin 或简单校验 Job（如主键/枚举值检查） |
| 10 | **实时数仓分层** | ODS/DWD/DWS/ADS 的示例或文档 | 在现有 CDC + Hudi 基础上，增加分层说明或一个小型分层示例 |
| 11 | **Spark MLlib / Flink ML** | 离线/在线特征或简单模型 | 可选：一个 Spark ML 或 Flink ML 的示例 Pipeline |
| 12 | **Presto/Trino** | 多源即席查询 | 可选：新模块或文档，查询 Hive/Hudi/对象存储 |

---

## 三、现有模块内的可增强点

- **Spark**
  - 已有 Delta 写；可补充：Delta 时间旅行/回滚、与 Hive 表联动（若引入 Hive）。
- **Flink**
  - 已有 Kafka；可补充：Flink 状态 TTL、多 Sink（Kafka + ES + HBase）同一作业。
- **HBase**
  - 建议：批量 Get/Scan 过滤、与 Spark DataFrame 读写、与 Flink 维表 join。
- **Hudi**
  - 已有增量查询；可补充：Clustering、Compaction 配置示例或说明。
- **DataX**
  - 可补充：写 ES、写 Kafka（若插件可用），以及“断点续传/增量位点落库”（如 Redis/MySQL）的说明或示例。

---

## 四、推荐实施顺序（按收益/成本）

1. **Kafka 独立模块**：补齐“消息队列”这一大块，且 Flink/Spark 端到端都依赖它。
2. **HBase 进阶**：在现有模块上扩展即可，无需新仓库，面试常问。
3. **Elasticsearch 模块**：检索与日志分析场景常见，便于讲“Lambda/Kappa + 检索”架构。
4. **Hive 或 Spark-on-Hive**：数仓元数据与 SQL 数仓的基础，便于讲分层与离线链路。
5. **Redis 维表 / 端到端实时链路**：在现有 Flink 上增强即可，突出“实时 join 与多 Sink”。
6. **OLAP（ClickHouse/Doris）与调度**：有精力再做，完善“报表 + 调度”故事。

---

## 五、总结表

| 维度 | 已有 | 缺口 |
|------|------|------|
| 计算 | Spark 批/流、Flink 批/流、容错与优化 | 无 |
| 消息 | Kafka 仅作 Flink/Spark/CDC 的 connector | Kafka 独立示例、事务/语义 |
| 存储 | HBase 基础、Hudi、Delta（Spark） | HBase 进阶、Hive、ES、OLAP |
| 同步 | DataX 批、Flink CDC 实时 | 调度编排、断点落库示例 |
| 数据湖 | Hudi、Delta | 分层说明/示例、Compaction 等 |
| 维表/缓存 | 无 | Redis 维表 |
| 调度/治理 | 无 | Airflow/DolphinScheduler、质量/血缘（可选） |

按上述顺序补齐 **Kafka 独立模块** 与 **HBase 进阶** 后，项目在“常见大数据组件 + 生产向示例”上的覆盖面会明显更完整，面试时也更容易串联成一套完整的数据链路故事。

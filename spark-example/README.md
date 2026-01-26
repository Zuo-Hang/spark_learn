# Spark 模块

Apache Spark 学习模块，包含批处理、流处理和 Delta Lake 示例，提供生产环境级别的配置和最佳实践。

## 功能特性

### 基础示例
- **BatchJob**: 基础批处理作业，演示用户消费汇总
- **AdvancedBatchJob**: 高级批处理，包含窗口函数、UDF、自定义输出
- **StreamingDeltaJob**: Structured Streaming 演示，含 watermark、滑动窗口及 Delta 输出

### 生产环境示例（新增）
- **ProductionBatchJob**: 生产级批处理作业
  - 生产环境资源配置
  - 数据质量检查
  - 错误处理和重试机制
  - 性能优化（广播变量、分区优化、小文件合并）
  - 监控和日志

- **ProductionStreamingJob**: 生产级流处理作业
  - Kafka集成（消费和写入）
  - 状态管理和容错（Checkpoint、Watermark）
  - 数据质量检查
  - 背压处理
  - 监控和告警

- **SparkOptimizationExample**: Spark性能优化示例
  - 缓存策略优化
  - 小文件合并
  - 数据倾斜处理
  - 分区优化
  - 广播变量使用
  - 列裁剪和谓词下推

- **SparkConfigManager**: 配置管理工具类
  - 生产环境配置模板
  - 开发环境配置
  - 流处理配置
  - 配置应用和管理

## 快速开始

### 方式一：本地运行（无需Docker）

1. 编译项目：
```bash
cd spark-example
mvn clean package
```

2. 运行基础批处理作业：
```bash
mvn exec:java -Dexec.mainClass=com.example.sparklearn.BatchJob
```

3. 运行生产级批处理作业：
```bash
mvn exec:java -Dexec.mainClass=com.example.sparklearn.ProductionBatchJob \
  -Dexec.args="src/main/resources/data target/output/production_batch 2024-05-01"
```

4. 运行生产级流处理作业（需要Kafka）：
```bash
mvn exec:java -Dexec.mainClass=com.example.sparklearn.ProductionStreamingJob \
  -Dexec.args="localhost:9092 purchase-events purchase-aggregated target/checkpoints/streaming"
```

5. 运行优化示例：
```bash
mvn exec:java -Dexec.mainClass=com.example.sparklearn.SparkOptimizationExample
```

### 方式二：使用Docker环境

1. 启动Spark集群：
```bash
cd spark-example
docker-compose up -d
```

2. 查看Spark Web UI：
访问 http://localhost:8080

3. 提交作业到集群：
```bash
# 需要先打包
mvn clean package

# 提交到Spark集群
docker exec -it spark-master spark-submit \
  --class com.example.sparklearn.ProductionBatchJob \
  --master spark://spark-master:7077 \
  --executor-memory 4g \
  --executor-cores 4 \
  /path/to/spark-module-example-0.1.0-SNAPSHOT-shaded.jar \
  /data/input /data/output 2024-05-01
```

4. 停止集群：
```bash
docker-compose down
```

## 生产环境最佳实践

### 1. 资源配置

#### 批处理作业配置

```java
// 核心资源
spark.executor.memory = 4g
spark.executor.cores = 4
spark.executor.instances = 10
spark.driver.memory = 2g

// 动态资源分配（推荐）
spark.dynamicAllocation.enabled = true
spark.dynamicAllocation.minExecutors = 2
spark.dynamicAllocation.maxExecutors = 20
spark.dynamicAllocation.initialExecutors = 5
```

#### 流处理作业配置

```java
// 流式处理特定配置
spark.sql.streaming.checkpointLocation = hdfs://namenode:9000/checkpoints
spark.sql.streaming.stopGracefullyOnShutdown = true
spark.streaming.backpressure.enabled = true
```

### 2. 性能优化

#### 自适应执行（推荐启用）

```java
spark.sql.adaptive.enabled = true
spark.sql.adaptive.coalescePartitions.enabled = true
spark.sql.adaptive.skewJoin.enabled = true
```

#### 并行度配置

```java
// 根据数据量调整
spark.default.parallelism = 200
spark.sql.shuffle.partitions = 200

// 流处理
spark.sql.shuffle.partitions = 200
```

#### 小文件处理

```java
// 合并小分区
spark.sql.adaptive.coalescePartitions.enabled = true

// 控制分区大小
spark.sql.files.maxPartitionBytes = 134217728  // 128MB

// 写入时控制文件数
df.repartition(targetPartitions).write()...
```

### 3. 数据倾斜处理

#### 方法1：添加随机前缀

```java
df.withColumn("salt", floor(rand() * 10))
  .withColumn("salted_key", concat(col("salt"), lit("_"), col("key")))
```

#### 方法2：自适应执行自动处理（推荐）

```java
spark.sql.adaptive.skewJoin.enabled = true
```

#### 方法3：过滤热点数据单独处理

```java
// 识别热点数据
Dataset<Row> hotData = df.groupBy("key")
  .agg(count("*").alias("cnt"))
  .filter(col("cnt") > threshold);

// 分别处理
Dataset<Row> normalData = df.join(hotData, "key", "left_anti");
Dataset<Row> hotDataProcessed = df.join(hotData, "key", "inner")
  .repartition(20, col("key"));
```

### 4. 缓存策略

#### 选择合适的存储级别

```java
// 小表（< 10MB）：MEMORY_ONLY
df.persist(StorageLevel.MEMORY_ONLY())

// 中等表（10MB-100MB）：MEMORY_AND_DISK
df.persist(StorageLevel.MEMORY_AND_DISK())

// 大表（> 100MB）：MEMORY_AND_DISK_SER（序列化）
df.persist(StorageLevel.MEMORY_AND_DISK_SER())
```

#### 缓存使用原则

- 只缓存会被多次使用的DataFrame
- 不再使用时及时释放：`df.unpersist()`
- 避免缓存过大的数据

### 5. 广播变量

#### 小表关联优化

```java
// 方法1：使用hint
df1.join(df2.hint("broadcast"), "key")

// 方法2：设置自动广播阈值
spark.conf().set("spark.sql.autoBroadcastJoinThreshold", "10485760")  // 10MB
```

### 6. 数据质量检查

```java
// 检查空值
long nullCount = df.filter(col("column").isNull()).count();

// 检查重复
long duplicateCount = df.groupBy("key")
  .agg(count("*").alias("cnt"))
  .filter(col("cnt") > 1)
  .count();

// 检查数据范围
long invalidCount = df.filter(col("amount") < 0).count();
```

### 7. 流处理最佳实践

#### Checkpoint配置

```java
// 必须配置Checkpoint用于容错
spark.sql.streaming.checkpointLocation = hdfs://namenode:9000/checkpoints
```

#### Watermark配置

```java
// 处理延迟数据
df.withWatermark("event_time", "1 hour")
  .groupBy(window(col("event_time"), "1 hour"), col("key"))
  .agg(sum("amount"))
```

#### 背压处理

```java
spark.streaming.backpressure.enabled = true
spark.streaming.backpressure.initialRate = 1000
```

### 8. 容错配置

```java
// 任务重试
spark.task.maxAttempts = 4
spark.stage.maxConsecutiveAttempts = 4

// 网络超时
spark.network.timeout = 600s
spark.executor.heartbeatInterval = 30s
```

### 9. 监控和日志

#### 关键指标

- **执行时间**: 监控作业执行时间
- **资源使用**: CPU、内存使用率
- **数据量**: 输入/输出记录数
- **失败率**: 任务失败次数
- **数据延迟**: 流处理中的数据延迟

#### 日志配置

```java
// 使用SLF4J进行日志记录
Logger logger = LoggerFactory.getLogger(YourClass.class);
logger.info("Processing data: {}", recordCount);
logger.error("Error occurred", exception);
```

### 10. 输出优化

#### 分区策略

```java
// 按查询常用字段分区
df.write()
  .partitionBy("date", "category")
  .parquet("output/path")
```

#### 文件格式选择

- **Parquet**: 列式存储，压缩率高，适合分析查询
- **Delta**: 支持ACID事务、时间旅行，适合数据湖
- **ORC**: 列式存储，适合Hive集成

#### 压缩配置

```java
spark.sql.parquet.compression.codec = snappy
spark.sql.orc.compression.codec = snappy
```

## 性能调优检查清单

- [ ] 启用自适应执行
- [ ] 合理设置并行度
- [ ] 处理数据倾斜
- [ ] 优化小文件问题
- [ ] 使用广播变量优化小表关联
- [ ] 选择合适的缓存策略
- [ ] 启用列裁剪和谓词下推
- [ ] 配置合理的Checkpoint
- [ ] 设置Watermark处理延迟数据
- [ ] 监控关键指标

## 数据文件

- `src/main/resources/data/users.csv`: 用户基础信息
- `src/main/resources/data/purchases.csv`: 购买记录
- `src/main/resources/data/streaming_purchases/`: 流式数据JSON文件

## 输出位置

- 批处理输出：`target/output/`
- 流式处理输出：`target/delta/streaming_window/`
- Checkpoint：`target/checkpoints/`

## 下一步建议

- 集成到实际数据管道
- 添加更多数据源支持
- 实现自动化监控和告警
- 性能基准测试和调优
- 集成调度系统（Airflow、DolphinScheduler）

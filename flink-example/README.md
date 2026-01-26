# Flink 模块

Apache Flink 学习模块，包含批处理、流处理和状态管理示例，提供生产环境级别的配置和最佳实践。

## 功能特性

### 基础示例
- **BatchJob**: Flink批处理基础示例
- **StreamingJob**: Flink流处理基础示例

### 生产环境示例（新增）
- **ProductionBatchJob**: 生产级批处理作业
  - 生产环境资源配置
  - 容错机制（重启策略、Checkpoint）
  - 性能优化（并行度、状态后端）
  - 监控和日志

- **ProductionStreamingJob**: 生产级流处理作业
  - Kafka集成（消费和写入）
  - 状态管理（ValueState、窗口状态）
  - 容错机制（Checkpoint、Watermark、重启策略）
  - 背压处理
  - 监控和日志

- **FlinkOptimizationExample**: Flink性能优化示例
  - 状态后端选择（HashMap、RocksDB）
  - 背压处理
  - 并行度优化
  - 资源优化（内存、网络）
  - Checkpoint优化

- **FaultToleranceExample**: 容错机制示例
  - Checkpoint配置和使用
  - Savepoint创建和恢复
  - 重启策略（固定延迟、指数退避、失败率）
  - 状态恢复
  - 精确一次语义保证

## 快速开始

### 方式一：本地运行（无需Docker）

1. 编译项目：
```bash
cd flink-example
mvn clean package
```

2. 运行基础批处理作业：
```bash
mvn exec:java -Dexec.mainClass=com.example.flinklearn.BatchJob
```

3. 运行生产级批处理作业：
```bash
mvn exec:java -Dexec.mainClass=com.example.flinklearn.ProductionBatchJob \
  -Dexec.args="src/main/resources/data/input.txt target/output/flink_batch"
```

4. 运行生产级流处理作业（需要Kafka）：
```bash
mvn exec:java -Dexec.mainClass=com.example.flinklearn.ProductionStreamingJob \
  -Dexec.args="localhost:9092 purchase-events purchase-aggregated file:///tmp/flink/checkpoints"
```

5. 运行优化示例：
```bash
mvn exec:java -Dexec.mainClass=com.example.flinklearn.FlinkOptimizationExample
```

6. 运行容错示例：
```bash
mvn exec:java -Dexec.mainClass=com.example.flinklearn.FaultToleranceExample
```

### 方式二：使用Docker环境

1. 启动Flink集群：
```bash
cd flink-example
docker-compose up -d
```

2. 查看Flink Web UI：
访问 http://localhost:8081

3. 提交作业到集群：
```bash
# 需要先打包
mvn clean package

# 提交到Flink集群
docker exec -it flink-jobmanager flink run \
  -c com.example.flinklearn.ProductionBatchJob \
  --parallelism 4 \
  /path/to/flink-module-example-0.1.0-SNAPSHOT-shaded.jar \
  /data/input /data/output
```

4. 停止集群：
```bash
docker-compose down
```

## 生产环境最佳实践

### 1. Checkpoint配置

```java
// 必须启用Checkpoint，用于容错和状态恢复
env.enableCheckpointing(60000); // 建议60秒
env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
env.getCheckpointConfig().setCheckpointTimeout(600000); // 10分钟
env.getCheckpointConfig().enableExternalizedCheckpoints(
    ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
```

**关键点**：
- Checkpoint间隔建议60-300秒，根据数据量调整
- 必须使用EXACTLY_ONCE模式保证数据一致性
- 启用外部化Checkpoint，便于作业恢复
- Checkpoint存储到HDFS等持久化存储

### 2. 状态后端选择

#### HashMapStateBackend（适合小状态，< 100MB）

```java
env.setStateBackend(new HashMapStateBackend());
env.getCheckpointConfig().setCheckpointStorage(
    new FileSystemCheckpointStorage("hdfs://namenode:9000/flink/checkpoints"));
```

**优点**：快速，低延迟  
**缺点**：受JVM堆内存限制

#### RocksDBStateBackend（适合大状态，> 100MB，生产环境推荐）

```java
env.setStateBackend(new EmbeddedRocksDBStateBackend());
env.getCheckpointConfig().setCheckpointStorage(
    new FileSystemCheckpointStorage("hdfs://namenode:9000/flink/checkpoints"));
```

**优点**：支持大状态，不受JVM堆内存限制  
**缺点**：性能略低于HashMap

### 3. 重启策略

#### 固定延迟重启（推荐用于大多数场景）

```java
env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
    3, // 最多重启3次
    Time.of(10, TimeUnit.SECONDS) // 每次重启间隔10秒
));
```

#### 指数退避重启（适合需要逐渐增加重启间隔的场景）

```java
env.setRestartStrategy(RestartStrategies.exponentialDelayRestart(
    Time.of(1, TimeUnit.SECONDS), // 初始延迟
    Time.of(60, TimeUnit.SECONDS), // 最大延迟
    2.0, // 指数因子
    Time.of(10, TimeUnit.SECONDS), // 重置间隔
    0.1 // 抖动因子
));
```

#### 失败率重启（适合需要限制失败率的场景）

```java
env.setRestartStrategy(RestartStrategies.failureRateRestart(
    3, // 时间窗口内最大失败次数
    Time.of(5, TimeUnit.MINUTES), // 时间窗口
    Time.of(10, TimeUnit.SECONDS) // 重启间隔
));
```

### 4. 并行度配置

```java
// 设置全局并行度
env.setParallelism(4);

// 为特定算子设置并行度
stream.map(...).setParallelism(8);
```

**建议**：
- Kafka源：并行度 = Kafka分区数
- CPU密集型：并行度 = CPU核心数
- I/O密集型：并行度 = CPU核心数 * 2-3
- 根据数据量动态调整

### 5. 背压处理

Flink自动处理背压，但可以优化：

```java
// 调整缓冲区大小
env.setBufferTimeout(100); // 毫秒

// 调整网络缓冲区
env.getConfig().setNetworkBufferTimeout(100);

// 优化算子性能
// - 使用异步I/O
// - 优化序列化
// - 减少状态访问
```

### 6. 资源优化

#### TaskManager内存配置（flink-conf.yaml）

```yaml
taskmanager.memory.process.size: 4096m
taskmanager.memory.flink.size: 3072m
taskmanager.memory.managed.fraction: 0.4
taskmanager.memory.network.fraction: 0.2
```

#### 网络内存配置

```java
config.set(TaskManagerOptions.NETWORK_MEMORY_FRACTION, 0.2f);
config.set(TaskManagerOptions.NETWORK_MEMORY_MIN, MemorySize.parse("64mb"));
config.set(TaskManagerOptions.NETWORK_MEMORY_MAX, MemorySize.parse("1gb"));
```

### 7. Kafka集成

#### 消费Kafka

```java
Properties kafkaProps = new Properties();
kafkaProps.setProperty("bootstrap.servers", "localhost:9092");
kafkaProps.setProperty("group.id", "flink-consumer-group");
kafkaProps.setProperty("auto.offset.reset", "latest");
kafkaProps.setProperty("enable.auto.commit", "false"); // Flink管理offset

FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>(
    topic,
    new SimpleStringSchema(),
    kafkaProps
);

kafkaConsumer.setStartFromLatest(); // 或 setStartFromEarliest()
DataStream<String> stream = env.addSource(kafkaConsumer);
```

#### 写入Kafka

```java
FlinkKafkaProducer<String> kafkaProducer = new FlinkKafkaProducer<>(
    topic,
    new SimpleStringSchema(),
    kafkaProps
);

stream.addSink(kafkaProducer);
```

### 8. 状态管理

#### ValueState（单值状态）

```java
ValueStateDescriptor<Double> descriptor = new ValueStateDescriptor<>(
    "total-amount",
    TypeInformation.of(Double.class)
);
ValueState<Double> state = getRuntimeContext().getState(descriptor);

// 使用
Double current = state.value();
state.update(newValue);
```

#### ListState（列表状态）

```java
ListStateDescriptor<String> descriptor = new ListStateDescriptor<>(
    "items",
    TypeInformation.of(String.class)
);
ListState<String> state = getRuntimeContext().getListState(descriptor);

// 使用
state.add(value);
Iterable<String> values = state.get();
```

#### MapState（映射状态）

```java
MapStateDescriptor<String, Double> descriptor = new MapStateDescriptor<>(
    "key-value-state",
    TypeInformation.of(String.class),
    TypeInformation.of(Double.class)
);
MapState<String, Double> state = getRuntimeContext().getMapState(descriptor);

// 使用
state.put(key, value);
Double value = state.get(key);
```

### 9. Watermark和事件时间

```java
// 设置Watermark策略
WatermarkStrategy<Event> watermarkStrategy = WatermarkStrategy
    .<Event>forBoundedOutOfOrderness(Duration.ofSeconds(10))
    .withTimestampAssigner((event, timestamp) -> event.getTimestamp());

DataStream<Event> stream = env.addSource(source)
    .assignTimestampsAndWatermarks(watermarkStrategy);

// 使用事件时间窗口
stream.keyBy(Event::getKey)
    .window(TumblingEventTimeWindows.of(Time.minutes(5)))
    .aggregate(new AggregateFunction())
```

### 10. Savepoint操作

#### 创建Savepoint

```bash
flink savepoint <jobId> <savepointPath>
```

#### 从Savepoint恢复

```bash
flink run -s <savepointPath> -c com.example.flinklearn.ProductionStreamingJob <jar>
```

#### 取消作业并创建Savepoint

```bash
flink cancel -s <savepointPath> <jobId>
```

### 11. 监控和告警

#### 关键指标

- **Checkpoint成功率**: 监控Checkpoint是否成功
- **数据延迟**: 监控数据处理的延迟
- **背压指标**: 监控是否有背压
- **资源使用**: CPU、内存使用率
- **重启次数**: 监控作业重启频率

#### 告警规则

- Checkpoint失败率 > 5%
- 数据延迟 > 5分钟
- 1小时内重启次数 > 3次
- 背压持续 > 10分钟

## 性能优化检查清单

- [ ] 启用Checkpoint
- [ ] 选择合适的状态后端
- [ ] 配置合理的重启策略
- [ ] 设置合适的并行度
- [ ] 优化状态访问（减少状态操作）
- [ ] 使用异步I/O（访问外部系统）
- [ ] 优化序列化（使用Kryo）
- [ ] 配置合理的Watermark
- [ ] 监控关键指标
- [ ] 定期创建Savepoint

## 数据文件

- `src/main/resources/data/input.txt`: 示例输入数据

## 输出位置

- 批处理输出：`target/output/`
- Checkpoint：`file:///tmp/flink/checkpoints/` 或 `hdfs://namenode:9000/flink/checkpoints/`

## 下一步建议

- 集成到实际数据管道
- 添加更多数据源支持
- 实现自动化监控和告警
- 性能基准测试和调优
- 集成调度系统（Airflow、DolphinScheduler）

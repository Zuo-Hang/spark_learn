# Flink CDC 模块

Flink CDC (Change Data Capture) 学习模块，包含生产环境级别的CDC数据同步示例。

## 功能特性

### 支持的CDC连接器
- **MySQL CDC**: 基于binlog的变更捕获
- **PostgreSQL CDC**: 基于逻辑复制的变更捕获
- **多表同步**: 同时同步多个表并进行关联处理

### 目标系统集成
- **Kafka**: CDC数据实时同步到Kafka
- **Hudi**: CDC数据实时同步到Hudi数据湖
- **控制台输出**: 用于开发和调试

### 示例代码

1. **MySQLCDCExample**: MySQL CDC基础示例
   - 全量+增量同步
   - 生产环境配置（Checkpoint、容错等）

2. **MySQLCDCToKafka**: MySQL CDC到Kafka
   - 实时数据同步到Kafka
   - Debezium JSON格式
   - 精确一次语义

3. **MySQLCDCToHudi**: MySQL CDC到Hudi
   - 实时数据同步到Hudi数据湖
   - 支持Upsert和Delete
   - 分区和压缩配置

4. **PostgreSQLCDCExample**: PostgreSQL CDC示例
   - 基于逻辑复制
   - 全量+增量同步

5. **MultiTableCDCExample**: 多表CDC同步
   - 同时同步多个表
   - 表关联处理
   - 统一输出

## 快速开始

### 前置要求

- Java 11+
- Maven 3.8+
- Docker & Docker Compose

### 启动环境

1. 启动所有服务（MySQL、PostgreSQL、Kafka、Flink）：

```bash
cd flink-cdc-example
docker-compose up -d
```

2. 等待服务启动完成（约30-60秒）：

```bash
# 检查服务状态
docker-compose ps

# 查看日志
docker-compose logs -f mysql
```

3. 访问Flink Web UI：
   - http://localhost:8081

### 运行示例

#### 1. MySQL CDC基础示例

```bash
# 编译
mvn clean package

# 运行
mvn exec:java -Dexec.mainClass=com.example.flinkcdc.MySQLCDCExample
```

#### 2. MySQL CDC到Kafka

```bash
mvn exec:java -Dexec.mainClass=com.example.flinkcdc.MySQLCDCToKafka
```

查看Kafka中的数据：
```bash
docker exec -it flink-cdc-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders-cdc \
  --from-beginning
```

#### 3. MySQL CDC到Hudi

```bash
mvn exec:java -Dexec.mainClass=com.example.flinkcdc.MySQLCDCToHudi
```

#### 4. PostgreSQL CDC示例

**注意**：PostgreSQL需要先配置逻辑复制：

```bash
# 进入PostgreSQL容器
docker exec -it flink-cdc-postgres psql -U postgres -d testdb

# 创建逻辑复制槽
SELECT * FROM pg_create_logical_replication_slot('flink_slot', 'pgoutput');

# 创建发布
CREATE PUBLICATION flink_publication FOR TABLE customers;
```

然后运行：
```bash
mvn exec:java -Dexec.mainClass=com.example.flinkcdc.PostgreSQLCDCExample
```

#### 5. 多表CDC同步

```bash
mvn exec:java -Dexec.mainClass=com.example.flinkcdc.MultiTableCDCExample
```

### 提交作业到Flink集群

```bash
# 打包
mvn clean package

# 提交到Flink集群
docker exec -it flink-cdc-jobmanager flink run \
  -c com.example.flinkcdc.MySQLCDCExample \
  /path/to/flink-cdc-example-0.1.0-SNAPSHOT-shaded.jar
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

### 2. 状态后端配置

```java
// 生产环境建议使用RocksDB状态后端
env.setStateBackend(new EmbeddedRocksDBStateBackend());
env.getCheckpointConfig().setCheckpointStorage("hdfs://namenode:port/flink/checkpoints");
```

**关键点**：
- 使用RocksDB支持大状态
- Checkpoint存储到HDFS等持久化存储
- 配置足够的TaskManager内存

### 3. 重启策略

```java
// 固定延迟重启策略
env.setRestartStrategy(
    RestartStrategies.fixedDelayRestart(
        3, // 最多重启3次
        Time.seconds(10) // 每次重启间隔10秒
    )
);
```

**关键点**：
- 根据业务需求设置重启次数
- 避免无限重启导致资源浪费
- 监控重启次数，及时告警

### 4. 并行度配置

```java
// 根据数据量和资源情况设置
env.setParallelism(4); // 建议2-8之间
```

**关键点**：
- 单表CDC通常并行度为1-2
- 多表同步可以设置更高并行度
- 考虑数据库连接数限制

### 5. MySQL CDC配置

```sql
'scan.startup.mode' = 'initial',  -- initial: 全量+增量, latest-offset: 仅增量
'scan.incremental.snapshot.enabled' = 'true',  -- 启用增量快照
'scan.incremental.snapshot.chunk.size' = '8096',  -- 快照块大小
'connection.pool.size' = '20',  -- 连接池大小
'heartbeat.interval.ms' = '30000'  -- 心跳间隔
```

**关键点**：
- `initial`模式适合首次同步，包含历史数据
- `latest-offset`模式适合仅同步增量数据
- 增量快照可以避免全表扫描，提高性能
- 合理设置连接池大小，避免数据库压力

### 6. Kafka配置

```sql
'sink.delivery-guarantee' = 'exactly-once',  -- 精确一次语义
'sink.partitioner' = 'fixed',  -- 分区策略
'format' = 'debezium-json'  -- 保留CDC元数据
```

**关键点**：
- 使用exactly-once保证数据不丢失不重复
- Debezium格式保留CDC元数据（op、ts_ms等）
- 根据业务需求选择分区策略

### 7. 监控和告警

**关键指标**：
- Checkpoint成功率
- 数据延迟（lag）
- 重启次数
- 吞吐量（records/s）

**告警规则**：
- Checkpoint失败率 > 5%
- 数据延迟 > 5分钟
- 1小时内重启次数 > 3次

### 8. 数据库配置

#### MySQL配置

确保MySQL启用binlog：
```ini
[mysqld]
log-bin=mysql-bin
binlog-format=row
binlog-row-image=full
server-id=1
```

#### PostgreSQL配置

确保PostgreSQL启用逻辑复制：
```ini
wal_level = logical
max_replication_slots = 4
max_wal_senders = 4
```

### 9. 数据格式选择

- **Debezium JSON**: 保留完整CDC元数据，适合下游需要知道变更类型的场景
- **JSON**: 简单格式，适合简单数据同步
- **Avro**: 压缩率高，适合大数据量场景

### 10. 故障处理

**常见问题**：

1. **Checkpoint失败**
   - 检查状态后端配置
   - 检查存储空间
   - 增加Checkpoint超时时间

2. **数据延迟**
   - 检查数据库性能
   - 调整并行度
   - 检查网络延迟

3. **连接失败**
   - 检查数据库连接配置
   - 检查防火墙规则
   - 增加连接池大小

## 性能优化

### 1. 增量快照优化

```sql
'scan.incremental.snapshot.chunk.size' = '8096'  -- 根据表大小调整
'scan.snapshot.fetch.size' = '1024'  -- 每次获取记录数
```

### 2. 并行度优化

- 单表CDC：并行度1-2
- 多表同步：并行度 = 表数量
- 大表同步：可以设置更高并行度

### 3. 内存优化

```yaml
taskmanager.memory.process.size: 4096m
taskmanager.memory.network.fraction: 0.2
```

## 数据一致性保证

### 1. 精确一次语义

- 启用Checkpoint
- 使用EXACTLY_ONCE模式
- Kafka使用事务写入

### 2. 幂等性处理

- 目标系统支持幂等写入
- 使用主键作为唯一标识
- 处理重复数据

### 3. 数据校验

- 定期对比源表和目标表数据量
- 监控数据延迟
- 设置数据质量检查

## 停止服务

```bash
docker-compose down

# 删除数据卷（谨慎操作）
docker-compose down -v
```

## 下一步建议

- 集成到实际数据管道
- 添加数据转换和清洗逻辑
- 实现监控和告警
- 性能调优和压力测试
- 添加更多CDC连接器（Oracle、MongoDB等）

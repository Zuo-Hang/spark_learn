# Hudi 模块

Apache Hudi 学习模块，包含 Spark 和 Flink 集成示例，演示 Upsert、Delete、增量查询等功能。

## 功能特性

### Spark + Hudi
- **SparkHudiBasicOps**: 基础操作示例
  - 表创建和数据写入
  - Upsert 操作（更新和插入）
  - Delete 操作
  - 数据读取

- **SparkHudiIncrementalQuery**: 增量查询示例
  - 增量数据读取
  - 时间旅行查询（Time Travel）
  - 多版本数据管理

### Flink + Hudi
- **FlinkHudiExample**: Flink SQL 操作 Hudi 表
  - 使用 Flink SQL 创建 Hudi 表
  - 数据插入和查询
  - Upsert 操作

## Hudi 核心概念

### 表类型
- **COPY_ON_WRITE (COW)**: 写时复制，更新时重写整个文件
- **MERGE_ON_READ (MOR)**: 读时合并，更新时写入增量日志

### 操作类型
- **insert**: 插入新数据
- **upsert**: 更新或插入（如果记录存在则更新，不存在则插入）
- **delete**: 删除记录
- **bulk_insert**: 批量插入

### 关键特性
- **Upsert**: 支持更新和插入操作
- **Delete**: 支持记录级删除
- **增量查询**: 读取指定时间点之后的数据变更
- **时间旅行**: 查询历史某个时间点的数据快照
- **自动小文件管理**: 自动合并小文件，优化存储

## 快速开始

### 前置要求

- Java 11+
- Maven 3.8+
- Spark 3.5+（用于 Spark 示例）
- Flink 1.18+（用于 Flink 示例）

### 编译项目

```bash
cd hudi-example
mvn clean package
```

### 运行示例

#### Spark + Hudi 基础操作

```bash
mvn exec:java -Dexec.mainClass=com.example.hudilearn.SparkHudiBasicOps
```

此示例演示：
1. 初始数据写入
2. 数据读取
3. Upsert 操作（更新 user001，插入 user004）
4. Delete 操作（删除 user002）

#### Spark + Hudi 增量查询

```bash
mvn exec:java -Dexec.mainClass=com.example.hudilearn.SparkHudiIncrementalQuery
```

此示例演示：
1. 多版本数据写入（Commit 1 和 Commit 2）
2. 全量数据读取
3. 增量查询（读取指定 commit 之后的数据）
4. 时间旅行查询（读取历史快照）

#### Flink + Hudi 示例

```bash
mvn exec:java -Dexec.mainClass=com.example.hudilearn.FlinkHudiExample
```

此示例演示：
1. 使用 Flink SQL 创建 Hudi 表
2. 数据插入
3. 数据查询
4. Upsert 操作

## 输出位置

所有示例的输出数据存储在：
- Spark 示例：`target/hudi/spark_basic_ops/` 和 `target/hudi/incremental_query/`
- Flink 示例：`target/hudi/flink_example/`

## Hudi vs Delta Lake

| 特性 | Hudi | Delta Lake |
|------|------|------------|
| 表类型 | COW / MOR | 仅一种类型 |
| Upsert | ✅ 原生支持 | ✅ 支持 |
| Delete | ✅ 支持 | ✅ 支持 |
| 增量查询 | ✅ 支持 | ✅ 支持 |
| 时间旅行 | ✅ 支持 | ✅ 支持 |
| 流式写入 | ✅ 支持 | ✅ 支持 |
| 小文件管理 | ✅ 自动管理 | ✅ 自动管理 |
| Flink 集成 | ✅ 原生支持 | ⚠️ 需要额外配置 |

## 配置说明

### Spark 配置

在创建 SparkSession 时需要添加：

```java
.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
.config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
```

### Hudi 表配置选项

- `hoodie.datasource.write.table.type`: 表类型（COPY_ON_WRITE 或 MERGE_ON_READ）
- `hoodie.datasource.write.operation`: 操作类型（insert/upsert/delete）
- `hoodie.datasource.write.recordkey.field`: 主键字段
- `hoodie.datasource.write.partitionpath.field`: 分区字段
- `hoodie.datasource.write.table.name`: 表名

## 最佳实践

1. **选择表类型**：
   - COW：适合读多写少的场景
   - MOR：适合写多读少的场景

2. **分区设计**：
   - 合理设计分区字段，避免小文件问题
   - 分区字段应该是查询常用的过滤条件

3. **主键设计**：
   - 主键应该是唯一且稳定的
   - 避免使用会频繁变更的字段作为主键

4. **增量查询**：
   - 使用增量查询可以大幅减少数据扫描量
   - 适合 ETL 场景，只处理变更的数据

## 下一步建议

- 尝试使用 MERGE_ON_READ 表类型
- 探索 Hudi 的索引机制（Bloom Index、Simple Index）
- 集成到实际的数据管道中
- 学习 Hudi 的 Compaction 机制

# Big Data Demo

多模块大数据组件学习项目，每个模块独立演示一种大数据组件的使用。

## 项目结构

```
big_data_demo/
├── pom.xml                    # 父POM，管理所有模块
├── spark-example/             # Spark模块
│   ├── pom.xml
│   ├── docker-compose.yml
│   ├── README.md
│   └── src/
├── flink-example/             # Flink模块
│   ├── pom.xml
│   ├── docker-compose.yml
│   ├── README.md
│   └── src/
├── hbase-example/             # HBase模块
│   ├── pom.xml
│   ├── docker-compose.yml
│   ├── README.md
│   └── src/
├── hudi-example/              # Hudi模块
│   ├── pom.xml
│   ├── docker-compose.yml
│   ├── README.md
│   └── src/
├── flink-cdc-example/         # Flink CDC模块
│   ├── pom.xml
│   ├── docker-compose.yml
│   ├── README.md
│   └── src/
├── datax-example/             # DataX模块
│   ├── pom.xml
│   ├── docker-compose.yml
│   ├── README.md
│   └── src/
└── README.md                  # 本文件
```

## 模块说明

### Spark 模块
- **位置**: `spark-example/`
- **功能**: Apache Spark 批处理、流处理和 Delta Lake 示例
- **包含作业**:
  - `BatchJob`: 基础批处理作业
  - `AdvancedBatchJob`: 高级批处理（窗口函数、UDF）
  - `StreamingDeltaJob`: Structured Streaming 示例

### Flink 模块
- **位置**: `flink-example/`
- **功能**: Apache Flink 批处理和流处理示例
- **包含作业**:
  - `BatchJob`: Flink批处理示例
  - `StreamingJob`: Flink流处理示例

### HBase 模块
- **位置**: `hbase-example/`
- **功能**: Apache HBase 表操作和数据读写示例
- **包含作业**:
  - `BasicOperations`: HBase基础操作（创建表、插入、查询、扫描）

### Hudi 模块
- **位置**: `hudi-example/`
- **功能**: Apache Hudi 数据湖存储框架，支持 Spark 和 Flink 集成
- **包含作业**:
  - `SparkHudiBasicOps`: Spark + Hudi 基础操作（写入、Upsert、Delete）
  - `SparkHudiIncrementalQuery`: Spark + Hudi 增量查询和时间旅行
  - `FlinkHudiExample`: Flink SQL 操作 Hudi 表

### Flink CDC 模块
- **位置**: `flink-cdc-example/`
- **功能**: Flink CDC (Change Data Capture) 数据同步，生产环境级别配置
- **包含作业**:
  - `MySQLCDCExample`: MySQL CDC基础示例（全量+增量同步）
  - `MySQLCDCToKafka`: MySQL CDC到Kafka实时同步
  - `MySQLCDCToHudi`: MySQL CDC到Hudi数据湖同步
  - `PostgreSQLCDCExample`: PostgreSQL CDC示例
  - `MultiTableCDCExample`: 多表CDC同步和关联处理

### DataX 模块
- **位置**: `datax-example/`
- **功能**: DataX 批处理数据同步工具，适合定时批量同步场景
- **包含配置**:
  - `mysql-to-hdfs.json`: MySQL到HDFS全量同步
  - `mysql-to-hbase.json`: MySQL到HBase同步
  - `mysql-incremental.json`: MySQL增量同步到HDFS
  - `postgres-to-hdfs.json`: PostgreSQL到HDFS同步
- **包含代码**:
  - `DataXJobRunner`: DataX作业运行器
  - `DataXConfigGenerator`: 动态配置生成器

## 快速开始

### 前置要求

- Java 11+
- Maven 3.8+
- Docker & Docker Compose（可选，用于运行集群环境）

### 构建所有模块

在项目根目录执行：

```bash
mvn clean package
```

### 运行单个模块

每个模块都可以独立运行，有两种方式：

#### 方式一：本地运行（无需Docker）

进入对应模块目录，直接运行：

```bash
# Spark模块
cd spark-example
mvn exec:java -Dexec.mainClass=com.example.sparklearn.BatchJob

# Flink模块
cd flink-example
mvn exec:java -Dexec.mainClass=com.example.flinklearn.StreamingJob

# HBase模块
cd hbase-example
mvn exec:java -Dexec.mainClass=com.example.hbaselearn.BasicOperations

# Hudi模块
cd hudi-example
mvn exec:java -Dexec.mainClass=com.example.hudilearn.SparkHudiBasicOps

# Flink CDC模块
cd flink-cdc-example
docker-compose up -d  # 先启动MySQL、PostgreSQL、Kafka等
mvn exec:java -Dexec.mainClass=com.example.flinkcdc.MySQLCDCExample

# DataX模块
cd datax-example
docker-compose up -d  # 启动MySQL、PostgreSQL、HDFS、HBase等
# 需要先下载DataX完整包，然后运行：
# python /opt/datax/bin/datax.py /opt/datax/job/mysql-to-hdfs.json
```

#### 方式二：使用Docker环境（推荐）

每个模块都配备了独立的 `docker-compose.yml`，可以一键启动所需环境：

```bash
# Spark模块
cd spark-example
docker-compose up -d
# 访问 http://localhost:8080 查看Spark Web UI

# Flink模块
cd flink-example
docker-compose up -d
# 访问 http://localhost:8081 查看Flink Web UI

# HBase模块
cd hbase-example
docker-compose up -d
# 访问 http://localhost:16010 查看HBase Web UI

# Hudi模块
cd hudi-example
docker-compose up -d
# 访问 http://localhost:8080 查看Spark Web UI
# 访问 http://localhost:8081 查看Flink Web UI

# Flink CDC模块
cd flink-cdc-example
docker-compose up -d
# 访问 http://localhost:8081 查看Flink Web UI
# MySQL: localhost:3306
# PostgreSQL: localhost:5432
# Kafka: localhost:9092
```

停止Docker环境：

```bash
docker-compose down
```

## 模块详细文档

每个模块都有独立的 README 文档，包含：
- 详细的功能说明
- 运行方式（本地/Docker）
- 数据文件说明
- 输出位置

查看方式：
- Spark: `spark-example/README.md`
- Flink: `flink-example/README.md`
- HBase: `hbase-example/README.md`
- Hudi: `hudi-example/README.md`
- Flink CDC: `flink-cdc-example/README.md`
- DataX: `datax-example/README.md`

## 添加新模块

要添加新的大数据组件模块：

1. 在项目根目录下创建新模块目录
2. 在父 `pom.xml` 的 `<modules>` 中添加新模块
3. 创建模块的 `pom.xml`（继承父POM）
4. 创建模块的 `docker-compose.yml`（如需要）
5. 创建模块的 `README.md`
6. 编写示例代码

## 技术栈

- **构建工具**: Maven
- **Java版本**: 11
- **Spark版本**: 3.5.1
- **Flink版本**: 1.18.1
- **HBase版本**: 2.5.8
- **Hudi版本**: 0.13.1
- **Flink CDC版本**: 2.4.1
- **DataX版本**: 最新版本（需从GitHub下载）
- **容器化**: Docker Compose

## 下一步建议

- 扩展各模块的业务逻辑和示例
- 增加配置化输入参数与输出目标
- 补充单元测试与集成测试
- 添加更多大数据组件模块（如Kafka、Elasticsearch等）

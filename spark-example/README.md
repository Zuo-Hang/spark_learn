# Spark 模块

Apache Spark 学习模块，包含批处理、流处理和 Delta Lake 示例。

## 功能特性

- **BatchJob**: 基础批处理作业，演示用户消费汇总
- **AdvancedBatchJob**: 高级批处理，包含窗口函数、UDF、自定义输出
- **StreamingDeltaJob**: Structured Streaming 演示，含 watermark、滑动窗口及 Delta 输出

## 快速开始

### 方式一：本地运行（无需Docker）

1. 编译项目：
```bash
cd modules/spark
mvn clean package
```

2. 运行批处理作业：
```bash
mvn exec:java -Dexec.mainClass=com.example.sparklearn.BatchJob
```

3. 运行高级批处理作业：
```bash
mvn exec:java -Dexec.mainClass=com.example.sparklearn.AdvancedBatchJob
```

4. 运行流式作业：
```bash
mvn exec:java -Dexec.mainClass=com.example.sparklearn.StreamingDeltaJob
```

### 方式二：使用Docker环境

1. 启动Spark集群：
```bash
cd modules/spark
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
  --class com.example.sparklearn.BatchJob \
  --master spark://spark-master:7077 \
  /path/to/spark-module-example-0.1.0-SNAPSHOT-shaded.jar
```

4. 停止集群：
```bash
docker-compose down
```

## 数据文件

- `src/main/resources/data/users.csv`: 用户基础信息
- `src/main/resources/data/purchases.csv`: 购买记录
- `src/main/resources/data/streaming_purchases/`: 流式数据JSON文件

## 输出位置

- 批处理输出：`target/output/window_udf_job/`
- 流式处理输出：`target/delta/streaming_window/`

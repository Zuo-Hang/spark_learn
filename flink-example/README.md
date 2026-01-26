# Flink 模块

Apache Flink 学习模块，包含批处理和流处理示例。

## 功能特性

- **BatchJob**: Flink批处理示例
- **StreamingJob**: Flink流处理示例，包含窗口计算

## 快速开始

### 方式一：本地运行（无需Docker）

1. 编译项目：
```bash
cd modules/flink
mvn clean package
```

2. 运行批处理作业：
```bash
mvn exec:java -Dexec.mainClass=com.example.flinklearn.BatchJob
```

3. 运行流处理作业：
```bash
mvn exec:java -Dexec.mainClass=com.example.flinklearn.StreamingJob
```

### 方式二：使用Docker环境

1. 启动Flink集群：
```bash
cd modules/flink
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
  -c com.example.flinklearn.StreamingJob \
  /path/to/flink-module-example-0.1.0-SNAPSHOT-shaded.jar
```

4. 停止集群：
```bash
docker-compose down
```

## 数据文件

- `src/main/resources/data/input.txt`: 示例输入数据

## 输出位置

- 作业输出：`target/output/`

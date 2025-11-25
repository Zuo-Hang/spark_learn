# spark-learn

基于 Apache Spark 的本地批处理练手项目骨架。

## 快速开始

1. 确保本地安装 Java 11+ 与 Maven 3.8+。
2. 在项目根目录执行：

   ```bash
   mvn clean package
   ```

3. 运行批处理作业：

   ```bash
   mvn exec:java -Dexec.mainClass=com.example.sparklearn.BatchJob
   ```

   或使用打包好的 fat jar：

   ```bash
   java -jar target/spark-learn-0.1.0-SNAPSHOT-shaded.jar
   ```

## 项目结构

- `src/main/java/com/example/sparklearn/BatchJob.java`：示例批处理作业，读取 mock 数据并输出用户消费汇总。
- `src/main/java/com/example/sparklearn/AdvancedBatchJob.java`：包含窗口函数、UDF、自定义输出示例。
- `src/main/java/com/example/sparklearn/StreamingDeltaJob.java`：Structured Streaming 演示，含 watermark、滑动窗口及 Delta 输出。
- `src/main/resources/data/*.csv`：样例输入数据，可按需替换或扩展。
- `pom.xml`：Maven 构建配置，包含 Spark 依赖与打包插件。

## 下一步建议

- 扩展数据源与业务逻辑，例如分区、窗口分析、UDF。
- 增加配置化输入参数与输出目标（CSV、Parquet 等）。
- 补充单元测试与集成测试，练习数据驱动的测试用例设计。

## 高级练习

运行高级示例，体验窗口函数、UDF 与写出文件：

```bash
mvn exec:java -Dexec.mainClass=com.example.sparklearn.AdvancedBatchJob -Dexec.classpathScope=compile
# 或使用胖包
java -cp target/spark-learn-0.1.0-SNAPSHOT-shaded.jar com.example.sparklearn.AdvancedBatchJob
```

生成的 CSV/Parquet 位于 `target/output/window_udf_job/`，可用 Spark 或常规工具查看。

## 流式练习（watermark + Delta）

准备好依赖后（`mvn clean package`），使用胖包启动：

```bash
java -cp target/spark-learn-0.1.0-SNAPSHOT-shaded.jar com.example.sparklearn.StreamingDeltaJob
```

说明：

- 数据来自 `src/main/resources/data/streaming_purchases/`，按文件触发式模拟流式输入，可自行追加文件练习。
- 作业将为事件时间设置 `12h` watermark，并以 `1d` 大小/`12h` 滑动窗口聚合。
- 结果输出到 Delta 目录 `target/delta/streaming_window/`（分别存放明细与窗口聚合），可使用 `spark-shell` 或 `delta` 命令行进一步查询。


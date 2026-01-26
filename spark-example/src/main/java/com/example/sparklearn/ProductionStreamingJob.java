package com.example.sparklearn;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeoutException;

/**
 * 生产环境级别的流处理作业
 * 
 * 包含：
 * 1. Kafka集成（消费和写入）
 * 2. 状态管理和容错（Checkpoint、Watermark）
 * 3. 数据质量检查
 * 4. 性能优化（背压处理、并行度调整）
 * 5. 监控和告警
 */
public class ProductionStreamingJob {

    private static final Logger logger = LoggerFactory.getLogger(ProductionStreamingJob.class);

    public static void main(String[] args) throws StreamingQueryException, TimeoutException {
        // 从命令行参数获取配置
        String kafkaBootstrapServers = args.length > 0 ? args[0] : "localhost:9092";
        String inputTopic = args.length > 1 ? args[1] : "purchase-events";
        String outputTopic = args.length > 2 ? args[2] : "purchase-aggregated";
        String checkpointLocation = args.length > 3 ? args[3] : "target/checkpoints/streaming";

        SparkSession spark = null;
        try {
            // ========== 1. 创建生产环境级别的SparkSession ==========
            spark = createProductionSparkSession();

            JavaSparkContext ctx = JavaSparkContext.fromSparkContext(spark.sparkContext());
            ctx.setLogLevel("WARN");

            logger.info("Starting production streaming job");
            logger.info("Kafka servers: {}, Input topic: {}, Output topic: {}", 
                    kafkaBootstrapServers, inputTopic, outputTopic);

            // ========== 2. 从Kafka读取流数据 ==========
            Dataset<Row> purchaseStream = readFromKafka(spark, kafkaBootstrapServers, inputTopic);

            // ========== 3. 数据转换和处理 ==========
            Dataset<Row> processedStream = processStream(purchaseStream);

            // ========== 4. 窗口聚合 ==========
            Dataset<Row> aggregatedStream = aggregateWithWindow(processedStream);

            // ========== 5. 写入Kafka ==========
            StreamingQuery query = writeToKafka(aggregatedStream, kafkaBootstrapServers, 
                    outputTopic, checkpointLocation);

            // ========== 6. 监控和等待 ==========
            monitorQuery(query);

        } catch (Exception e) {
            logger.error("Production streaming job failed", e);
            throw new RuntimeException("Streaming job execution failed", e);
        } finally {
            if (spark != null) {
                // 注意：流式作业通常不停止SparkSession，这里仅用于演示
                // spark.stop();
            }
        }
    }

    /**
     * 创建生产环境级别的SparkSession（流式处理配置）
     */
    private static SparkSession createProductionSparkSession() {
        SparkSession.Builder builder = SparkSession.builder()
                .appName("production-streaming-job")
                .master("local[*]")
                // ========== 核心资源配置 ==========
                .config("spark.executor.memory", "4g")
                .config("spark.executor.cores", "4")
                .config("spark.driver.memory", "2g")
                // ========== 流式处理配置 ==========
                .config("spark.sql.streaming.checkpointLocation", "target/checkpoints")
                .config("spark.sql.streaming.stopGracefullyOnShutdown", "true") // 优雅关闭
                .config("spark.sql.streaming.stopTimeout", "60s")
                // ========== Kafka配置 ==========
                .config("spark.sql.streaming.kafka.consumer.cache.enabled", "false") // 禁用缓存避免内存问题
                // ========== 背压处理 ==========
                .config("spark.streaming.backpressure.enabled", "true") // 启用背压
                .config("spark.streaming.backpressure.initialRate", "1000") // 初始速率
                // ========== 性能优化 ==========
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
                .config("spark.sql.shuffle.partitions", "200")
                // ========== 序列化配置 ==========
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                // ========== 容错配置 ==========
                .config("spark.task.maxAttempts", "4")
                .config("spark.maxRemoteBlockSizeFetchToMem", "512m");

        return builder.getOrCreate();
    }

    /**
     * 从Kafka读取流数据
     */
    private static Dataset<Row> readFromKafka(SparkSession spark, String bootstrapServers, String topic) {
        logger.info("Reading from Kafka topic: {}", topic);

        Dataset<Row> kafkaStream = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", bootstrapServers)
                .option("subscribe", topic)
                .option("startingOffsets", "latest") // 生产环境可能使用 earliest 或指定offset
                .option("failOnDataLoss", "false") // 容错：数据丢失不失败
                .option("kafka.consumer.poll.timeoutMs", "512")
                .option("maxOffsetsPerTrigger", "10000") // 每次触发最多处理1万条
                .load();

        // 解析JSON数据
        StructType purchaseSchema = new StructType()
                .add("purchase_id", DataTypes.LongType, false)
                .add("user_id", DataTypes.IntegerType, false)
                .add("amount", DataTypes.DoubleType, false)
                .add("event_time", DataTypes.StringType, false);

        Dataset<Row> purchaseStream = kafkaStream
                .select(
                        functions.from_json(
                                functions.col("value").cast(DataTypes.StringType),
                                purchaseSchema
                        ).alias("data"),
                        functions.col("timestamp").alias("kafka_timestamp")
                )
                .select(
                        functions.col("data.purchase_id"),
                        functions.col("data.user_id"),
                        functions.col("data.amount"),
                        functions.to_timestamp(functions.col("data.event_time")).alias("event_ts"),
                        functions.col("kafka_timestamp")
                )
                .filter(functions.col("purchase_id").isNotNull()); // 数据质量过滤

        return purchaseStream;
    }

    /**
     * 流数据处理
     */
    private static Dataset<Row> processStream(Dataset<Row> purchaseStream) {
        logger.info("Processing stream data...");

        // 注册UDF
        SparkSession spark = purchaseStream.sparkSession();
        spark.udf().register("amountBucket", (Double amount) -> {
            if (amount == null) return "UNKNOWN";
            if (amount >= 150) return "HIGH";
            if (amount >= 100) return "MEDIUM";
            return "LOW";
        }, DataTypes.StringType);

        // 数据增强
        Dataset<Row> processedStream = purchaseStream
                .withColumn("amount_bucket", functions.callUDF("amountBucket", functions.col("amount")))
                .withColumn("processing_time", functions.current_timestamp())
                .withColumn("event_date", functions.to_date(functions.col("event_ts")));

        return processedStream;
    }

    /**
     * 窗口聚合（带Watermark处理延迟数据）
     */
    private static Dataset<Row> aggregateWithWindow(Dataset<Row> processedStream) {
        logger.info("Aggregating with window...");

        // 设置Watermark处理延迟数据（最多延迟1小时）
        Dataset<Row> withWatermark = processedStream
                .withWatermark("event_ts", "1 hour");

        // 滑动窗口聚合（1小时窗口，15分钟滑动）
        Dataset<Row> aggregatedStream = withWatermark
                .groupBy(
                        functions.window(functions.col("event_ts"), "1 hour", "15 minutes"),
                        functions.col("user_id"),
                        functions.col("amount_bucket")
                )
                .agg(
                        functions.sum("amount").alias("total_amount"),
                        functions.count("*").alias("order_count"),
                        functions.avg("amount").alias("avg_amount"),
                        functions.max("event_ts").alias("max_event_time")
                )
                .select(
                        functions.col("window.start").alias("window_start"),
                        functions.col("window.end").alias("window_end"),
                        functions.col("user_id"),
                        functions.col("amount_bucket"),
                        functions.col("total_amount"),
                        functions.col("order_count"),
                        functions.col("avg_amount"),
                        functions.col("max_event_time")
                );

        return aggregatedStream;
    }

    /**
     * 写入Kafka
     */
    private static StreamingQuery writeToKafka(Dataset<Row> aggregatedStream, 
            String bootstrapServers, String outputTopic, String checkpointLocation) 
            throws StreamingQueryException {
        logger.info("Writing to Kafka topic: {}", outputTopic);

        StreamingQuery query = aggregatedStream
                .select(
                        functions.col("window_start").cast(DataTypes.StringType).alias("key"),
                        functions.to_json(functions.struct(
                                functions.col("window_start"),
                                functions.col("window_end"),
                                functions.col("user_id"),
                                functions.col("amount_bucket"),
                                functions.col("total_amount"),
                                functions.col("order_count"),
                                functions.col("avg_amount")
                        )).alias("value")
                )
                .writeStream
                .format("kafka")
                .option("kafka.bootstrap.servers", bootstrapServers)
                .option("topic", outputTopic)
                .option("checkpointLocation", checkpointLocation)
                .outputMode("update") // update模式：只输出更新的窗口
                .trigger(Trigger.ProcessingTime("30 seconds")) // 每30秒触发一次
                .start();

        logger.info("Streaming query started, checkpoint location: {}", checkpointLocation);
        return query;
    }

    /**
     * 监控查询状态
     */
    private static void monitorQuery(StreamingQuery query) throws TimeoutException {
        logger.info("Monitoring streaming query...");

        // 定期打印查询状态
        new Thread(() -> {
            while (query.isActive()) {
                try {
                    Thread.sleep(60000); // 每分钟打印一次
                    logger.info("Streaming query status:");
                    logger.info("  Name: {}", query.name());
                    logger.info("  ID: {}", query.id());
                    logger.info("  Run ID: {}", query.runId());
                    logger.info("  Is Active: {}", query.isActive());
                    
                    // 获取最新进度
                    if (query.lastProgress() != null) {
                        logger.info("  Input rows per second: {}", 
                                query.lastProgress().inputRowsPerSecond());
                        logger.info("  Processed rows per second: {}", 
                                query.lastProgress().processedRowsPerSecond());
                    }
                } catch (Exception e) {
                    logger.error("Error monitoring query", e);
                }
            }
        }).start();

        // 等待查询终止
        query.awaitTermination();
    }
}

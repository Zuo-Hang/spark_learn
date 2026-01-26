package com.example.sparklearn;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * 生产环境级别的批处理作业
 * 
 * 包含：
 * 1. 生产环境配置（资源、并行度、动态分区等）
 * 2. 数据质量检查
 * 3. 错误处理和重试机制
 * 4. 性能优化（广播变量、分区优化、小文件合并）
 * 5. 监控和日志
 */
public class ProductionBatchJob {

    private static final Logger logger = LoggerFactory.getLogger(ProductionBatchJob.class);

    public static void main(String[] args) {
        // 从命令行参数获取配置
        String inputPath = args.length > 0 ? args[0] : "src/main/resources/data";
        String outputPath = args.length > 1 ? args[1] : "target/output/production_batch";
        String date = args.length > 2 ? args[2] : "2024-01-01";

        SparkSession spark = null;
        try {
            // ========== 1. 创建生产环境级别的SparkSession ==========
            spark = createProductionSparkSession();

            JavaSparkContext ctx = JavaSparkContext.fromSparkContext(spark.sparkContext());
            ctx.setLogLevel("WARN");

            logger.info("Starting production batch job for date: {}", date);
            logger.info("Input path: {}, Output path: {}", inputPath, outputPath);

            // ========== 2. 数据质量检查 ==========
            Dataset<Row> usersDf = loadAndValidateUsers(spark, inputPath);
            Dataset<Row> purchasesDf = loadAndValidatePurchases(spark, inputPath, date);

            // ========== 3. 使用广播变量优化小表关联 ==========
            // 对于小表（< 100MB），使用广播变量可以显著提升性能
            if (usersDf.count() < 100000) {
                usersDf = usersDf.cache(); // 缓存小表
                logger.info("Cached users table for broadcast join optimization");
            }

            // ========== 4. 数据转换和处理 ==========
            Dataset<Row> processedDf = processData(spark, usersDf, purchasesDf);

            // ========== 5. 数据质量验证 ==========
            validateProcessedData(processedDf);

            // ========== 6. 优化输出（合并小文件、分区） ==========
            writeOptimizedOutput(processedDf, outputPath, date);

            logger.info("Production batch job completed successfully");

        } catch (Exception e) {
            logger.error("Production batch job failed", e);
            throw new RuntimeException("Job execution failed", e);
        } finally {
            if (spark != null) {
                spark.stop();
            }
        }
    }

    /**
     * 创建生产环境级别的SparkSession
     */
    private static SparkSession createProductionSparkSession() {
        SparkSession.Builder builder = SparkSession.builder()
                .appName("production-batch-job")
                .master("local[*]") // 生产环境使用 yarn 或 k8s
                // ========== 核心资源配置 ==========
                .config("spark.executor.memory", "4g")
                .config("spark.executor.cores", "4")
                .config("spark.executor.instances", "10")
                .config("spark.driver.memory", "2g")
                .config("spark.driver.cores", "2")
                // ========== 动态资源分配 ==========
                .config("spark.dynamicAllocation.enabled", "true")
                .config("spark.dynamicAllocation.minExecutors", "2")
                .config("spark.dynamicAllocation.maxExecutors", "20")
                .config("spark.dynamicAllocation.initialExecutors", "5")
                // ========== 并行度配置 ==========
                .config("spark.default.parallelism", "200")
                .config("spark.sql.shuffle.partitions", "200")
                // ========== 性能优化配置 ==========
                .config("spark.sql.adaptive.enabled", "true") // 自适应执行
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true") // 合并小分区
                .config("spark.sql.adaptive.skewJoin.enabled", "true") // 处理数据倾斜
                .config("spark.sql.adaptive.localShuffleReader.enabled", "true")
                // ========== 序列化配置 ==========
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                .config("spark.kryoserializer.buffer.max", "512m")
                // ========== 网络配置 ==========
                .config("spark.network.timeout", "600s")
                .config("spark.executor.heartbeatInterval", "30s")
                // ========== 容错配置 ==========
                .config("spark.task.maxAttempts", "4")
                .config("spark.stage.maxConsecutiveAttempts", "4")
                // ========== 小文件处理 ==========
                .config("spark.sql.files.maxPartitionBytes", "134217728") // 128MB
                .config("spark.sql.files.minPartitionNum", "1")
                // ========== 压缩配置 ==========
                .config("spark.sql.parquet.compression.codec", "snappy")
                .config("spark.sql.orc.compression.codec", "snappy");

        return builder.getOrCreate();
    }

    /**
     * 加载并验证用户数据
     */
    private static Dataset<Row> loadAndValidateUsers(SparkSession spark, String inputPath) {
        logger.info("Loading users data from: {}/users.csv", inputPath);
        
        Dataset<Row> usersDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv(inputPath + "/users.csv");

        // 数据质量检查
        long totalCount = usersDf.count();
        long nullNameCount = usersDf.filter(functions.col("name").isNull()).count();
        long duplicateEmailCount = usersDf.groupBy("email")
                .agg(functions.count("*").alias("cnt"))
                .filter(functions.col("cnt").$greater(1))
                .count();

        logger.info("Users data quality check:");
        logger.info("  Total records: {}", totalCount);
        logger.info("  Null names: {}", nullNameCount);
        logger.info("  Duplicate emails: {}", duplicateEmailCount);

        if (nullNameCount > 0 || duplicateEmailCount > 0) {
            logger.warn("Data quality issues detected, but continuing processing");
        }

        // 数据清洗
        usersDf = usersDf.filter(functions.col("name").isNotNull())
                .dropDuplicates("email");

        return usersDf;
    }

    /**
     * 加载并验证购买数据
     */
    private static Dataset<Row> loadAndValidatePurchases(SparkSession spark, String inputPath, String date) {
        logger.info("Loading purchases data for date: {}", date);
        
        Dataset<Row> purchasesDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv(inputPath + "/purchases.csv")
                .withColumn("event_ts", functions.to_timestamp(functions.col("event_time")))
                .withColumn("event_date", functions.to_date(functions.col("event_ts")));

        // 按日期过滤
        purchasesDf = purchasesDf.filter(functions.col("event_date").equalTo(date));

        // 数据质量检查
        long totalCount = purchasesDf.count();
        long negativeAmountCount = purchasesDf.filter(functions.col("amount").$less(0)).count();
        long nullAmountCount = purchasesDf.filter(functions.col("amount").isNull()).count();

        logger.info("Purchases data quality check:");
        logger.info("  Total records: {}", totalCount);
        logger.info("  Negative amounts: {}", negativeAmountCount);
        logger.info("  Null amounts: {}", nullAmountCount);

        if (totalCount == 0) {
            throw new RuntimeException("No data found for date: " + date);
        }

        // 数据清洗
        purchasesDf = purchasesDf.filter(
                functions.col("amount").isNotNull()
                .and(functions.col("amount").$greaterEqual(0))
        );

        return purchasesDf;
    }

    /**
     * 数据处理和转换
     */
    private static Dataset<Row> processData(SparkSession spark, Dataset<Row> usersDf, Dataset<Row> purchasesDf) {
        logger.info("Processing data...");

        // 注册UDF
        spark.udf().register("amountBucket", (Double amount) -> {
            if (amount == null) return "UNKNOWN";
            if (amount >= 150) return "HIGH";
            if (amount >= 80) return "MEDIUM";
            return "LOW";
        }, DataTypes.StringType);

        // 关联处理（使用广播提示优化小表关联）
        Dataset<Row> joinedDf = purchasesDf.alias("p")
                .join(usersDf.alias("u").hint("broadcast"),
                        functions.col("p.user_id").equalTo(functions.col("u.user_id")),
                        "inner")
                .select(
                        functions.col("u.user_id"),
                        functions.col("u.name"),
                        functions.col("u.age"),
                        functions.col("p.purchase_id"),
                        functions.col("p.amount"),
                        functions.col("p.event_ts"),
                        functions.col("p.event_date")
                );

        // 数据增强
        Dataset<Row> enrichedDf = joinedDf
                .withColumn("amount_bucket", functions.callUDF("amountBucket", functions.col("amount")))
                .withColumn("processing_time", functions.current_timestamp());

        // 聚合统计
        Dataset<Row> aggregatedDf = enrichedDf
                .groupBy(
                        functions.col("event_date"),
                        functions.col("user_id"),
                        functions.col("amount_bucket")
                )
                .agg(
                        functions.sum("amount").alias("total_amount"),
                        functions.count("*").alias("order_count"),
                        functions.avg("amount").alias("avg_amount"),
                        functions.max("amount").alias("max_amount"),
                        functions.min("amount").alias("min_amount")
                )
                .orderBy(functions.col("event_date"), functions.col("user_id"));

        return aggregatedDf;
    }

    /**
     * 验证处理后的数据
     */
    private static void validateProcessedData(Dataset<Row> processedDf) {
        logger.info("Validating processed data...");

        long totalCount = processedDf.count();
        long nullAmountCount = processedDf.filter(functions.col("total_amount").isNull()).count();
        long negativeAmountCount = processedDf.filter(functions.col("total_amount").$less(0)).count();

        logger.info("Processed data validation:");
        logger.info("  Total records: {}", totalCount);
        logger.info("  Null amounts: {}", nullAmountCount);
        logger.info("  Negative amounts: {}", negativeAmountCount);

        if (totalCount == 0) {
            throw new RuntimeException("No data after processing");
        }

        if (negativeAmountCount > 0) {
            throw new RuntimeException("Invalid data detected: negative amounts");
        }
    }

    /**
     * 优化输出（合并小文件、合理分区）
     */
    private static void writeOptimizedOutput(Dataset<Row> processedDf, String outputPath, String date) {
        logger.info("Writing output to: {}", outputPath);

        // 重新分区以合并小文件（根据数据量动态调整）
        long recordCount = processedDf.count();
        int targetPartitions = (int) Math.max(1, Math.min(200, recordCount / 10000)); // 每分区约1万条记录
        
        logger.info("Repartitioning to {} partitions for optimal file size", targetPartitions);
        
        Dataset<Row> repartitionedDf = processedDf.repartition(targetPartitions, 
                functions.col("event_date"), functions.col("user_id"));

        // 写入Parquet格式（列式存储，压缩率高）
        repartitionedDf.write()
                .mode(SaveMode.Overwrite)
                .partitionBy("event_date", "user_id") // 按日期和用户分区
                .option("compression", "snappy")
                .option("parquet.block.size", "134217728") // 128MB块大小
                .parquet(outputPath + "/parquet");

        // 同时写入Delta格式（支持ACID事务、时间旅行等）
        repartitionedDf.write()
                .format("delta")
                .mode(SaveMode.Overwrite)
                .partitionBy("event_date", "user_id")
                .option("delta.autoOptimize.optimizeWrite", "true") // 自动优化写入
                .option("delta.autoOptimize.autoCompact", "true") // 自动压缩
                .save(outputPath + "/delta");

        logger.info("Output written successfully");
    }
}

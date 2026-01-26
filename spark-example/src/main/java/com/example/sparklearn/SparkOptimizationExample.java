package com.example.sparklearn;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.storage.StorageLevel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Spark性能优化示例
 * 
 * 演示：
 * 1. 缓存策略优化
 * 2. 小文件合并
 * 3. 数据倾斜处理
 * 4. 分区优化
 * 5. 广播变量使用
 * 6. 列裁剪和谓词下推
 */
public class SparkOptimizationExample {

    private static final Logger logger = LoggerFactory.getLogger(SparkOptimizationExample.class);

    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("spark-optimization-example")
                .master("local[*]")
                // 启用自适应执行
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
                .config("spark.sql.adaptive.skewJoin.enabled", "true")
                .getOrCreate();

        JavaSparkContext ctx = JavaSparkContext.fromSparkContext(spark.sparkContext());
        ctx.setLogLevel("WARN");

        try {
            // ========== 1. 缓存策略优化 ==========
            demonstrateCaching(spark);

            // ========== 2. 小文件合并 ==========
            demonstrateSmallFileCoalescing(spark);

            // ========== 3. 数据倾斜处理 ==========
            demonstrateSkewHandling(spark);

            // ========== 4. 分区优化 ==========
            demonstratePartitionOptimization(spark);

            // ========== 5. 广播变量 ==========
            demonstrateBroadcast(spark);

            // ========== 6. 列裁剪和谓词下推 ==========
            demonstratePredicatePushdown(spark);

        } finally {
            spark.stop();
        }
    }

    /**
     * 1. 缓存策略优化
     */
    private static void demonstrateCaching(SparkSession spark) {
        logger.info("=== 缓存策略优化 ===");

        Dataset<Row> usersDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/users.csv");

        // 策略1：对于会被多次使用的DataFrame，使用cache()
        usersDf.cache(); // 默认使用MEMORY_AND_DISK存储级别

        // 策略2：根据数据大小和访问模式选择存储级别
        // MEMORY_ONLY: 只存内存，最快但可能溢出
        // MEMORY_AND_DISK: 内存+磁盘，推荐
        // MEMORY_ONLY_SER: 序列化存储，节省内存
        // DISK_ONLY: 只存磁盘，最慢但最安全
        
        // 对于小表，使用MEMORY_ONLY
        if (usersDf.count() < 10000) {
            usersDf.persist(StorageLevel.MEMORY_ONLY());
        } else {
            usersDf.persist(StorageLevel.MEMORY_AND_DISK());
        }

        // 使用缓存的数据
        usersDf.show();
        usersDf.count(); // 第二次访问会从缓存读取

        // 不再使用时，释放缓存
        usersDf.unpersist();
    }

    /**
     * 2. 小文件合并
     */
    private static void demonstrateSmallFileCoalescing(SparkSession spark) {
        logger.info("=== 小文件合并 ===");

        Dataset<Row> purchasesDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/purchases.csv");

        // 问题：写入时会产生很多小文件
        // purchasesDf.write().mode(SaveMode.Overwrite).parquet("target/output/many-small-files");

        // 解决方案1：使用coalesce减少分区数
        purchasesDf.coalesce(1) // 合并为1个分区（注意：可能影响并行度）
                .write()
                .mode(SaveMode.Overwrite)
                .parquet("target/output/coalesced-files");

        // 解决方案2：使用repartition（会触发shuffle，但分区更均匀）
        long recordCount = purchasesDf.count();
        int targetPartitions = (int) Math.max(1, recordCount / 10000); // 每分区约1万条
        purchasesDf.repartition(targetPartitions)
                .write()
                .mode(SaveMode.Overwrite)
                .parquet("target/output/repartitioned-files");

        // 解决方案3：使用自适应执行自动合并（推荐）
        purchasesDf.write()
                .mode(SaveMode.Overwrite)
                .option("maxRecordsPerFile", 10000) // 每个文件最多1万条记录
                .parquet("target/output/adaptive-files");
    }

    /**
     * 3. 数据倾斜处理
     */
    private static void demonstrateSkewHandling(SparkSession spark) {
        logger.info("=== 数据倾斜处理 ===");

        Dataset<Row> usersDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/users.csv");

        Dataset<Row> purchasesDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/purchases.csv");

        // 问题：某些user_id的数据量特别大，导致数据倾斜

        // 解决方案1：添加随机前缀打散热点数据
        Dataset<Row> purchasesWithSalt = purchasesDf
                .withColumn("salt", functions.floor(functions.rand().multiply(10))) // 0-9的随机数
                .withColumn("salted_user_id", 
                        functions.concat(functions.col("salt"), functions.lit("_"), functions.col("user_id")));

        // 解决方案2：使用自适应执行自动处理倾斜（推荐，已启用）
        // spark.sql.adaptive.skewJoin.enabled = true

        // 解决方案3：过滤热点数据单独处理
        Dataset<Row> hotUsers = purchasesDf
                .groupBy("user_id")
                .agg(functions.count("*").alias("cnt"))
                .filter(functions.col("cnt").$greater(1000))
                .select("user_id");

        Dataset<Row> normalPurchases = purchasesDf
                .join(hotUsers, "user_id", "left_anti"); // 排除热点用户

        Dataset<Row> hotPurchases = purchasesDf
                .join(hotUsers, "user_id", "inner"); // 只处理热点用户

        // 分别处理
        normalPurchases.join(usersDf, "user_id").show();
        // 热点数据使用更细粒度的分区处理
        hotPurchases.repartition(20, functions.col("user_id"))
                .join(usersDf, "user_id")
                .show();
    }

    /**
     * 4. 分区优化
     */
    private static void demonstratePartitionOptimization(SparkSession spark) {
        logger.info("=== 分区优化 ===");

        Dataset<Row> purchasesDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/purchases.csv")
                .withColumn("event_ts", functions.to_timestamp(functions.col("event_time")))
                .withColumn("event_date", functions.to_date(functions.col("event_ts")));

        // 策略1：按查询常用的字段分区
        purchasesDf.write()
                .mode(SaveMode.Overwrite)
                .partitionBy("event_date") // 按日期分区，查询时可以直接过滤分区
                .parquet("target/output/partitioned-by-date");

        // 策略2：避免过度分区（太多小分区）
        // 好的分区：每个分区100MB-1GB
        // 坏的分区：每个分区只有几MB

        // 策略3：使用bucket（分桶）优化JOIN
        purchasesDf.write()
                .mode(SaveMode.Overwrite)
                .bucketBy(10, "user_id") // 按user_id分10个桶
                .saveAsTable("purchases_bucketed"); // 需要Hive支持

        logger.info("Partition optimization completed");
    }

    /**
     * 5. 广播变量（Broadcast Join）
     */
    private static void demonstrateBroadcast(SparkSession spark) {
        logger.info("=== 广播变量优化 ===");

        Dataset<Row> usersDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/users.csv");

        Dataset<Row> purchasesDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/purchases.csv");

        // 对于小表（< 100MB），使用广播变量可以避免shuffle
        // 方法1：使用hint强制广播
        Dataset<Row> result1 = purchasesDf
                .join(usersDf.hint("broadcast"), "user_id");

        // 方法2：设置自动广播阈值
        spark.conf().set("spark.sql.autoBroadcastJoinThreshold", "10485760"); // 10MB

        // 方法3：手动广播（对于RDD）
        // Broadcast<Map<Integer, String>> broadcastUsers = ctx.broadcast(userMap);

        result1.show();
    }

    /**
     * 6. 列裁剪和谓词下推
     */
    private static void demonstratePredicatePushdown(SparkSession spark) {
        logger.info("=== 列裁剪和谓词下推 ===");

        // 列裁剪：只读取需要的列
        Dataset<Row> purchasesDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/purchases.csv")
                .select("user_id", "amount", "event_time"); // 只选择需要的列

        // 谓词下推：在数据源层面过滤
        Dataset<Row> filteredDf = purchasesDf
                .filter(functions.col("amount").$greater(100)) // 过滤条件会下推到数据源
                .filter(functions.col("user_id").$greater(0));

        // 对于Parquet等列式存储，列裁剪和谓词下推效果更明显
        filteredDf.write()
                .mode(SaveMode.Overwrite)
                .parquet("target/output/filtered-parquet");

        // 读取时也会自动应用谓词下推
        Dataset<Row> readDf = spark.read()
                .parquet("target/output/filtered-parquet")
                .filter(functions.col("amount").$greater(150)); // 会在Parquet层面过滤

        readDf.show();
    }
}

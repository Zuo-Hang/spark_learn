package com.example.hudilearn;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.SaveMode;

import java.util.Arrays;
import java.util.List;

/**
 * Spark + Hudi 增量查询示例
 * 演示：时间旅行查询、增量读取
 */
public class SparkHudiIncrementalQuery {

    private static final String BASE_PATH = "target/hudi/incremental_query";
    private static final String TABLE_NAME = "user_events";

    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("spark-hudi-incremental-query")
                .master("local[*]")
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
                .getOrCreate();

        JavaSparkContext ctx = JavaSparkContext.fromSparkContext(spark.sparkContext());
        ctx.setLogLevel("WARN");

        try {
            // 1. 写入初始数据（Commit 1）
            System.out.println("=== Commit 1: 写入初始数据 ===");
            writeCommit1(spark);
            String commit1 = getLatestCommit(spark);
            System.out.println("Commit 1: " + commit1);

            // 2. 写入增量数据（Commit 2）
            System.out.println("\n=== Commit 2: 写入增量数据 ===");
            writeCommit2(spark);
            String commit2 = getLatestCommit(spark);
            System.out.println("Commit 2: " + commit2);

            // 3. 读取全量数据
            System.out.println("\n=== 读取全量数据 ===");
            readFullData(spark);

            // 4. 增量查询：读取Commit 1之后的数据
            System.out.println("\n=== 增量查询：读取Commit 1之后的数据 ===");
            readIncrementalData(spark, commit1);

            // 5. 时间旅行查询：读取Commit 1时的数据快照
            System.out.println("\n=== 时间旅行查询：读取Commit 1时的数据快照 ===");
            readTimeTravelData(spark, commit1);

        } finally {
            spark.stop();
        }
    }

    /**
     * Commit 1: 写入初始数据
     */
    private static void writeCommit1(SparkSession spark) {
        List<Row> data = Arrays.asList(
                org.apache.spark.sql.RowFactory.create("event001", "user001", "login", "2024-05-01 10:00:00"),
                org.apache.spark.sql.RowFactory.create("event002", "user002", "purchase", "2024-05-01 11:00:00")
        );

        org.apache.spark.sql.types.StructType schema = new org.apache.spark.sql.types.StructType()
                .add("event_id", org.apache.spark.sql.types.DataTypes.StringType, false)
                .add("user_id", org.apache.spark.sql.types.DataTypes.StringType, false)
                .add("event_type", org.apache.spark.sql.types.DataTypes.StringType, false)
                .add("event_time", org.apache.spark.sql.types.DataTypes.StringType, false);

        Dataset<Row> df = spark.createDataFrame(data, schema);

        df.write()
                .format("hudi")
                .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
                .option("hoodie.datasource.write.operation", "insert")
                .option("hoodie.datasource.write.recordkey.field", "event_id")
                .option("hoodie.datasource.write.table.name", TABLE_NAME)
                .option("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.SimpleKeyGenerator")
                .mode(SaveMode.Overwrite)
                .save(BASE_PATH);

        System.out.println("Commit 1 写入完成，共 " + df.count() + " 条记录");
    }

    /**
     * Commit 2: 写入增量数据
     */
    private static void writeCommit2(SparkSession spark) {
        List<Row> data = Arrays.asList(
                org.apache.spark.sql.RowFactory.create("event003", "user001", "logout", "2024-05-01 12:00:00"),
                org.apache.spark.sql.RowFactory.create("event004", "user003", "login", "2024-05-01 13:00:00")
        );

        org.apache.spark.sql.types.StructType schema = new org.apache.spark.sql.types.StructType()
                .add("event_id", org.apache.spark.sql.types.DataTypes.StringType, false)
                .add("user_id", org.apache.spark.sql.types.DataTypes.StringType, false)
                .add("event_type", org.apache.spark.sql.types.DataTypes.StringType, false)
                .add("event_time", org.apache.spark.sql.types.DataTypes.StringType, false);

        Dataset<Row> df = spark.createDataFrame(data, schema);

        df.write()
                .format("hudi")
                .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
                .option("hoodie.datasource.write.operation", "insert")
                .option("hoodie.datasource.write.recordkey.field", "event_id")
                .option("hoodie.datasource.write.table.name", TABLE_NAME)
                .option("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.SimpleKeyGenerator")
                .mode(SaveMode.Append)
                .save(BASE_PATH);

        System.out.println("Commit 2 写入完成，共 " + df.count() + " 条记录");
    }

    /**
     * 读取全量数据
     */
    private static void readFullData(SparkSession spark) {
        Dataset<Row> df = spark.read()
                .format("hudi")
                .load(BASE_PATH);

        System.out.println("全量数据总数: " + df.count());
        df.select("event_id", "user_id", "event_type", "event_time")
                .orderBy("event_id")
                .show(false);
    }

    /**
     * 增量查询：读取指定commit之后的数据
     */
    private static void readIncrementalData(SparkSession spark, String startCommit) {
        Dataset<Row> df = spark.read()
                .format("hudi")
                .option("hoodie.datasource.query.type", "incremental")
                .option("hoodie.datasource.read.begin.instanttime", startCommit)
                .load(BASE_PATH);

        System.out.println("增量数据总数: " + df.count());
        df.select("event_id", "user_id", "event_type", "event_time")
                .orderBy("event_id")
                .show(false);
    }

    /**
     * 时间旅行查询：读取指定commit时的数据快照
     */
    private static void readTimeTravelData(SparkSession spark, String commitTime) {
        Dataset<Row> df = spark.read()
                .format("hudi")
                .option("as.of.instant", commitTime)
                .load(BASE_PATH);

        System.out.println("时间旅行查询数据总数: " + df.count());
        df.select("event_id", "user_id", "event_type", "event_time")
                .orderBy("event_id")
                .show(false);
    }

    /**
     * 获取最新的commit时间
     */
    private static String getLatestCommit(SparkSession spark) {
        try {
            Dataset<Row> timeline = spark.read()
                    .format("hudi")
                    .option("hoodie.datasource.query.type", "snapshot")
                    .load(BASE_PATH);

            // 从Hudi元数据中获取最新的commit时间
            // 这里简化处理，实际应该从HoodieTimeline获取
            return String.valueOf(System.currentTimeMillis());
        } catch (Exception e) {
            // 如果获取失败，返回一个默认值
            return "0";
        }
    }
}

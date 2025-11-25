package com.example.sparklearn;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;

public class AdvancedBatchJob {

    public static void main(String[] args) {
        // 启动 SparkSession（local[*]），方便在本地练习
        SparkSession spark = SparkSession.builder()
                .appName("spark-learn-advanced-batch")
                .master("local[*]")
                .getOrCreate();

        // 通过 JavaSparkContext 把日志级别调到 WARN，保持输出干净
        JavaSparkContext ctx = JavaSparkContext.fromSparkContext(spark.sparkContext());
        ctx.setLogLevel("WARN");

        // 注册 UDF：把金额划分为档位，供后续列派生使用
        spark.udf().register("amountBucket", (Double amount) -> {
            if (amount == null) {
                return "UNKNOWN";
            }
            if (amount >= 150) {
                return "HIGH";
            }
            if (amount >= 80) {
                return "MEDIUM";
            }
            return "LOW";
        }, DataTypes.StringType);

        // 读取用户基础信息
        Dataset<Row> usersDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/users.csv");

        // 读取订单明细，并把事件时间转为 timestamp，为窗口计算做准备
        Dataset<Row> purchaseDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/purchases.csv")
                .withColumn("event_ts", functions.to_timestamp(functions.col("event_time")));

        // 关联用户与订单，形成宽表并保留分析所需字段
        Dataset<Row> joinedDf = usersDf.alias("u")
                .join(purchaseDf.alias("p"), functions.col("u.user_id").equalTo(functions.col("p.user_id")), "inner")
                .select(
                        functions.col("u.user_id"),
                        functions.col("u.name"),
                        functions.col("u.age"),
                        functions.col("p.purchase_id"),
                        functions.col("p.amount"),
                        functions.col("p.event_ts")
                );

        // 定义窗口：以用户为分区、按时间排序，支持累积/排名
        WindowSpec runningWindow = Window.partitionBy("user_id")
                .orderBy(functions.col("event_ts"))
                .rowsBetween(Window.unboundedPreceding(), Window.currentRow());

        // 基于窗口与 UDF 增强明细：累积金额、订单序号、金额档位
        Dataset<Row> enrichedDf = joinedDf
                .withColumn("running_total", functions.sum("amount").over(runningWindow))
                .withColumn("activity_rank", functions.row_number().over(runningWindow))
                .withColumn("amount_bucket", functions.callUDF("amountBucket", functions.col("amount")));

        // 按天聚合：额外派生 event_date，统计用户每日总额
        Dataset<Row> dailyWindowAgg = enrichedDf
                .withColumn("event_date", functions.to_date(functions.col("event_ts")))
                .groupBy(functions.col("event_date"), functions.col("user_id"))
                .agg(functions.sum("amount").alias("daily_amount"));

        // 写出结果：明细 CSV + 日聚合 Parquet（按 user_id 分区）
        String outputDir = "target/output/window_udf_job";
        enrichedDf.write()
                .mode(SaveMode.Overwrite)
                .option("header", true)
                .csv(outputDir + "/enriched_csv");

        dailyWindowAgg.write()
                .mode(SaveMode.Overwrite)
                .partitionBy("user_id")
                .parquet(outputDir + "/daily_amounts");

        // 显示结果
        enrichedDf.orderBy(functions.col("user_id"), functions.col("event_ts")).show(false);
        dailyWindowAgg.orderBy(functions.col("event_date"), functions.col("user_id")).show(false);

        spark.stop();
    }
}


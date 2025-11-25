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

/**
 * Structured Streaming 示例：
 * - 从文件流读取订单数据
 * - 使用自定义 watermark 与滑动窗口
 * - 将结果写入 Delta Lake 目录
 */
public class StreamingDeltaJob {

    public static void main(String[] args) throws StreamingQueryException {
        SparkSession spark = SparkSession.builder()
                .appName("spark-learn-streaming-delta")
                .master("local[2]")
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                .getOrCreate();

        JavaSparkContext ctx = JavaSparkContext.fromSparkContext(spark.sparkContext());
        ctx.setLogLevel("WARN");

        spark.udf().register("amountBucket", (Double amount) -> {
            if (amount == null) {
                return "UNKNOWN";
            }
            if (amount >= 150) {
                return "HIGH";
            }
            if (amount >= 100) {
                return "MEDIUM";
            }
            return "LOW";
        }, DataTypes.StringType);

        StructType purchaseSchema = new StructType()
                .add("purchase_id", DataTypes.LongType, false)
                .add("user_id", DataTypes.IntegerType, false)
                .add("amount", DataTypes.DoubleType, false)
                .add("event_time", DataTypes.StringType, false);

        Dataset<Row> usersDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/users.csv")
                .cache();

        Dataset<Row> purchaseStream = spark.readStream()
                .schema(purchaseSchema)
                .option("maxFilesPerTrigger", 1)
                .json("src/main/resources/data/streaming_purchases")
                .withColumn("event_ts", functions.to_timestamp(functions.col("event_time")));

        Dataset<Row> enrichedStream = purchaseStream.alias("p")
                .join(usersDf.alias("u"), functions.col("p.user_id").equalTo(functions.col("u.user_id")), "left")
                .withColumn("amount_bucket", functions.callUDF("amountBucket", functions.col("p.amount")))
                .select(
                        functions.col("p.purchase_id"),
                        functions.col("p.user_id"),
                        functions.col("u.name"),
                        functions.col("p.amount"),
                        functions.col("p.event_ts"),
                        functions.col("amount_bucket")
                );

        Dataset<Row> windowedAgg = enrichedStream
                .withWatermark("event_ts", "12 hours")
                .groupBy(
                        functions.window(functions.col("event_ts"), "1 day", "12 hours"),
                        functions.col("user_id"),
                        functions.col("amount_bucket")
                )
                .agg(functions.sum("amount").alias("window_amount"));

        String baseDir = "target/delta/streaming_window";

        StreamingQuery enrichedQuery = enrichedStream.writeStream()
                .format("delta")
                .outputMode("append")
                .option("checkpointLocation", baseDir + "/enriched/_checkpoint")
                .trigger(Trigger.Once())
                .start(baseDir + "/enriched/data");

        StreamingQuery windowQuery = windowedAgg.writeStream()
                .format("delta")
                .outputMode("append")
                .option("checkpointLocation", baseDir + "/windows/_checkpoint")
                .trigger(Trigger.Once())
                .start(baseDir + "/windows/data");

        enrichedQuery.awaitTermination();
        windowQuery.awaitTermination();

        spark.read().format("delta").load(baseDir + "/windows/data")
                .orderBy("user_id")
                .show(false);

        spark.stop();
    }
}


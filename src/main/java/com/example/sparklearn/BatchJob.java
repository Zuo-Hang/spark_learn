package com.example.sparklearn;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

public class BatchJob {

    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("spark-learn-batch")
                .master("local[*]")
                .getOrCreate();

        JavaSparkContext ctx = JavaSparkContext.fromSparkContext(spark.sparkContext());
        ctx.setLogLevel("WARN");

        Dataset<Row> usersDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/users.csv");

        Dataset<Row> purchaseDf = spark.read()
                .option("header", true)
                .option("inferSchema", true)
                .csv("src/main/resources/data/purchases.csv");

        Dataset<Row> aggregatedDf = usersDf.alias("u")
                .join(purchaseDf.alias("p"), functions.col("u.user_id").equalTo(functions.col("p.user_id")))
                .groupBy(
                        functions.col("u.user_id"),
                        functions.col("u.name"),
                        functions.col("u.age")
                )
                .agg(functions.sum(functions.col("p.amount")).alias("total_amount"))
                .withColumnRenamed("u.user_id", "user_id")
                .withColumnRenamed("u.name", "name")
                .withColumnRenamed("u.age", "age");

        aggregatedDf.orderBy(aggregatedDf.col("total_amount").desc()).show(false);

        spark.stop();
    }
}


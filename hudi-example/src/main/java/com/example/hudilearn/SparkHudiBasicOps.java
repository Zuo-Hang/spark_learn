package com.example.hudilearn;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.SaveMode;

import java.util.Arrays;
import java.util.List;

/**
 * Spark + Hudi 基础操作示例
 * 演示：表创建、数据写入、Upsert、Delete
 */
public class SparkHudiBasicOps {

    private static final String BASE_PATH = "target/hudi/spark_basic_ops";
    private static final String TABLE_NAME = "user_purchases";

    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("spark-hudi-basic-ops")
                .master("local[*]")
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
                .getOrCreate();

        JavaSparkContext ctx = JavaSparkContext.fromSparkContext(spark.sparkContext());
        ctx.setLogLevel("WARN");

        try {
            // 1. 初始数据写入
            System.out.println("=== 步骤1: 初始数据写入 ===");
            writeInitialData(spark);

            // 2. 读取数据
            System.out.println("\n=== 步骤2: 读取数据 ===");
            readData(spark);

            // 3. Upsert操作（更新和插入）
            System.out.println("\n=== 步骤3: Upsert操作 ===");
            upsertData(spark);

            // 4. 读取Upsert后的数据
            System.out.println("\n=== 步骤4: 读取Upsert后的数据 ===");
            readData(spark);

            // 5. Delete操作
            System.out.println("\n=== 步骤5: Delete操作 ===");
            deleteData(spark);

            // 6. 读取Delete后的数据
            System.out.println("\n=== 步骤6: 读取Delete后的数据 ===");
            readData(spark);

        } finally {
            spark.stop();
        }
    }

    /**
     * 初始数据写入
     */
    private static void writeInitialData(SparkSession spark) {
        List<Row> initialData = Arrays.asList(
                org.apache.spark.sql.RowFactory.create("user001", "Alice", 28, 120.5, "2024-05-01"),
                org.apache.spark.sql.RowFactory.create("user002", "Bob", 34, 85.0, "2024-05-01"),
                org.apache.spark.sql.RowFactory.create("user003", "Carol", 26, 200.0, "2024-05-02")
        );

        org.apache.spark.sql.types.StructType schema = new org.apache.spark.sql.types.StructType()
                .add("user_id", org.apache.spark.sql.types.DataTypes.StringType, false)
                .add("name", org.apache.spark.sql.types.DataTypes.StringType, false)
                .add("age", org.apache.spark.sql.types.DataTypes.IntegerType, false)
                .add("amount", org.apache.spark.sql.types.DataTypes.DoubleType, false)
                .add("purchase_date", org.apache.spark.sql.types.DataTypes.StringType, false);

        Dataset<Row> df = spark.createDataFrame(initialData, schema);

        df.write()
                .format("hudi")
                .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
                .option("hoodie.datasource.write.operation", "insert")
                .option("hoodie.datasource.write.recordkey.field", "user_id")
                .option("hoodie.datasource.write.partitionpath.field", "purchase_date")
                .option("hoodie.datasource.write.table.name", TABLE_NAME)
                .option("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.SimpleKeyGenerator")
                .mode(SaveMode.Overwrite)
                .save(BASE_PATH);

        System.out.println("初始数据写入完成，共 " + df.count() + " 条记录");
    }

    /**
     * 读取数据
     */
    private static void readData(SparkSession spark) {
        Dataset<Row> df = spark.read()
                .format("hudi")
                .load(BASE_PATH);

        System.out.println("当前数据总数: " + df.count());
        df.select("user_id", "name", "age", "amount", "purchase_date")
                .orderBy("user_id")
                .show(false);
    }

    /**
     * Upsert操作：更新现有记录并插入新记录
     */
    private static void upsertData(SparkSession spark) {
        List<Row> upsertData = Arrays.asList(
                // 更新现有记录
                org.apache.spark.sql.RowFactory.create("user001", "Alice", 29, 150.0, "2024-05-01"), // age和amount更新
                // 插入新记录
                org.apache.spark.sql.RowFactory.create("user004", "David", 30, 95.5, "2024-05-03")
        );

        org.apache.spark.sql.types.StructType schema = new org.apache.spark.sql.types.StructType()
                .add("user_id", org.apache.spark.sql.types.DataTypes.StringType, false)
                .add("name", org.apache.spark.sql.types.DataTypes.StringType, false)
                .add("age", org.apache.spark.sql.types.DataTypes.IntegerType, false)
                .add("amount", org.apache.spark.sql.types.DataTypes.DoubleType, false)
                .add("purchase_date", org.apache.spark.sql.types.DataTypes.StringType, false);

        Dataset<Row> df = spark.createDataFrame(upsertData, schema);

        df.write()
                .format("hudi")
                .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
                .option("hoodie.datasource.write.operation", "upsert")
                .option("hoodie.datasource.write.recordkey.field", "user_id")
                .option("hoodie.datasource.write.partitionpath.field", "purchase_date")
                .option("hoodie.datasource.write.table.name", TABLE_NAME)
                .option("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.SimpleKeyGenerator")
                .mode(SaveMode.Append)
                .save(BASE_PATH);

        System.out.println("Upsert操作完成");
    }

    /**
     * Delete操作：删除指定记录
     */
    private static void deleteData(SparkSession spark) {
        // 创建要删除的记录（只需要包含key字段）
        List<Row> deleteData = Arrays.asList(
                org.apache.spark.sql.RowFactory.create("user002", "Bob", 34, 85.0, "2024-05-01")
        );

        org.apache.spark.sql.types.StructType schema = new org.apache.spark.sql.types.StructType()
                .add("user_id", org.apache.spark.sql.types.DataTypes.StringType, false)
                .add("name", org.apache.spark.sql.types.DataTypes.StringType, false)
                .add("age", org.apache.spark.sql.types.DataTypes.IntegerType, false)
                .add("amount", org.apache.spark.sql.types.DataTypes.DoubleType, false)
                .add("purchase_date", org.apache.spark.sql.types.DataTypes.StringType, false);

        Dataset<Row> df = spark.createDataFrame(deleteData, schema);

        df.write()
                .format("hudi")
                .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
                .option("hoodie.datasource.write.operation", "delete")
                .option("hoodie.datasource.write.recordkey.field", "user_id")
                .option("hoodie.datasource.write.partitionpath.field", "purchase_date")
                .option("hoodie.datasource.write.table.name", TABLE_NAME)
                .option("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.SimpleKeyGenerator")
                .mode(SaveMode.Append)
                .save(BASE_PATH);

        System.out.println("Delete操作完成，已删除 user002");
    }
}

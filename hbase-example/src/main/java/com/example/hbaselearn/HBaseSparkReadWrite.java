package com.example.hbaselearn;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.ArrayList;
import java.util.List;

/**
 * HBase + Spark 读写示例
 *
 * 演示：
 * 1. 使用 Spark 并行写入 HBase（按分区批量 Put）
 * 2. 使用 Spark 并行读取 HBase（按分区 Scan），并转为 DataFrame
 *
 * 适用场景：离线批量导入/导出、Spark 批处理结果写入 HBase、从 HBase 做大规模扫描分析。
 */
public class HBaseSparkReadWrite {

    private static final String TABLE_NAME = "user_table";
    private static final String CF_INFO = "info";
    private static final String CF_DATA = "data";

    public static void main(String[] args) throws Exception {
        String zkQuorum = args.length > 0 ? args[0] : "localhost";
        String zkPort = args.length > 1 ? args[1] : "2181";

        SparkSession spark = SparkSession.builder()
                .appName("HBaseSparkReadWrite")
                .master("local[2]")
                .getOrCreate();
        JavaSparkContext jsc = JavaSparkContext.fromSparkContext(spark.sparkContext());

        Configuration hbaseConf = createHBaseConf(zkQuorum, zkPort);

        // ---------- 1. Spark 写入 HBase ----------
        List<Row> toWrite = new ArrayList<>();
        toWrite.add(RowFactory.create("spark_user_1", "Zhang", "25", "90"));
        toWrite.add(RowFactory.create("spark_user_2", "Li", "30", "85"));
        toWrite.add(RowFactory.create("spark_user_3", "Wang", "28", "92"));
        JavaRDD<Row> rddWrite = jsc.parallelize(toWrite, 2);

        StructType writeSchema = DataTypes.createStructType(new StructField[]{
                DataTypes.createStructField("rowkey", DataTypes.StringType, false),
                DataTypes.createStructField("name", DataTypes.StringType, false),
                DataTypes.createStructField("age", DataTypes.StringType, false),
                DataTypes.createStructField("score", DataTypes.StringType, false)
        });

        spark.createDataFrame(rddWrite, writeSchema).foreachPartition(partition -> {
            Configuration conf = createHBaseConf(zkQuorum, zkPort);
            try (Connection conn = ConnectionFactory.createConnection(conf);
                 Table table = conn.getTable(TableName.valueOf(TABLE_NAME))) {
                List<Put> batch = new ArrayList<>();
                while (partition.hasNext()) {
                    Row row = partition.next();
                    String rowkey = row.getString(0);
                    Put put = new Put(Bytes.toBytes(rowkey));
                    put.addColumn(Bytes.toBytes(CF_INFO), Bytes.toBytes("name"), Bytes.toBytes(row.getString(1)));
                    put.addColumn(Bytes.toBytes(CF_INFO), Bytes.toBytes("age"), Bytes.toBytes(row.getString(2)));
                    put.addColumn(Bytes.toBytes(CF_DATA), Bytes.toBytes("score"), Bytes.toBytes(row.getString(3)));
                    batch.add(put);
                    if (batch.size() >= 100) {
                        table.put(batch);
                        batch.clear();
                    }
                }
                if (!batch.isEmpty()) {
                    table.put(batch);
                }
            }
        });

        System.out.println("Spark -> HBase 写入完成");

        // ---------- 2. Spark 从 HBase 读取并转为 DataFrame ----------
        List<String> startRowKeys = new ArrayList<>();
        startRowKeys.add("spark_user_1");
        startRowKeys.add("user001");
        JavaRDD<String> keysRdd = jsc.parallelize(startRowKeys, 2);

        JavaRDD<Row> readRdd = keysRdd.mapPartitions(keys -> {
            Configuration conf = createHBaseConf(zkQuorum, zkPort);
            List<Row> result = new ArrayList<>();
            try (Connection conn = ConnectionFactory.createConnection(conf);
                 Table table = conn.getTable(TableName.valueOf(TABLE_NAME))) {
                while (keys.hasNext()) {
                    String startKey = keys.next();
                    Scan scan = new Scan().withStartRow(Bytes.toBytes(startKey)).setLimit(10);
                    try (ResultScanner scanner = table.getScanner(scan)) {
                        for (Result r : scanner) {
                            if (r.isEmpty()) continue;
                            String rk = Bytes.toString(r.getRow());
                            String name = Bytes.toString(r.getValue(Bytes.toBytes(CF_INFO), Bytes.toBytes("name")));
                            String age = Bytes.toString(r.getValue(Bytes.toBytes(CF_INFO), Bytes.toBytes("age")));
                            String score = Bytes.toString(r.getValue(Bytes.toBytes(CF_DATA), Bytes.toBytes("score")));
                            result.add(RowFactory.create(rk, name, age, score));
                        }
                    }
                }
            }
            return result.iterator();
        });

        StructType readSchema = DataTypes.createStructType(new StructField[]{
                DataTypes.createStructField("rowkey", DataTypes.StringType, false),
                DataTypes.createStructField("name", DataTypes.StringType, true),
                DataTypes.createStructField("age", DataTypes.StringType, true),
                DataTypes.createStructField("score", DataTypes.StringType, true)
        });

        Dataset<Row> df = spark.createDataFrame(readRdd, readSchema);
        System.out.println("Spark <- HBase 读取并转为 DataFrame:");
        df.show();

        spark.stop();
    }

    private static Configuration createHBaseConf(String zkQuorum, String zkPort) {
        Configuration conf = HBaseConfiguration.create();
        conf.set("hbase.zookeeper.quorum", zkQuorum);
        conf.set("hbase.zookeeper.property.clientPort", zkPort);
        return conf;
    }
}

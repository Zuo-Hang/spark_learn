package com.example.flinkcdc;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * MySQL CDC 到 Hudi 示例 - 生产环境级别
 * 
 * 典型生产场景：
 * 1. MySQL数据库变更实时同步到Hudi数据湖
 * 2. 支持Upsert操作（更新和插入）
 * 3. 支持Delete操作
 * 4. 数据湖格式，支持时间旅行查询
 */
public class MySQLCDCToHudi {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // 生产环境配置
        env.enableCheckpointing(60000);
        env.getCheckpointConfig().setCheckpointingMode(
            org.apache.flink.streaming.api.CheckpointingMode.EXACTLY_ONCE);
        env.setParallelism(2);
        env.setRestartStrategy(
            org.apache.flink.api.common.restartstrategy.RestartStrategies.fixedDelayRestart(3, 
                org.apache.flink.api.common.time.Time.seconds(10))
        );

        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inStreamingMode()
                .build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, settings);

        // ========== 创建MySQL CDC源表 ==========
        String createSourceTableSQL = 
            "CREATE TABLE mysql_source_products (\n" +
            "  product_id INT PRIMARY KEY NOT ENFORCED,\n" +
            "  product_name STRING,\n" +
            "  category STRING,\n" +
            "  price DECIMAL(10,2),\n" +
            "  stock INT,\n" +
            "  updated_at TIMESTAMP(3),\n" +
            "  PRIMARY KEY (product_id) NOT ENFORCED\n" +
            ") WITH (\n" +
            "  'connector' = 'mysql-cdc',\n" +
            "  'hostname' = 'mysql',\n" +
            "  'port' = '3306',\n" +
            "  'username' = 'root',\n" +
            "  'password' = '123456',\n" +
            "  'database-name' = 'testdb',\n" +
            "  'table-name' = 'products',\n" +
            "  'server-time-zone' = 'Asia/Shanghai',\n" +
            "  'scan.startup.mode' = 'initial',\n" +
            "  'scan.incremental.snapshot.enabled' = 'true'\n" +
            ")";

        tableEnv.executeSql(createSourceTableSQL);
        System.out.println("MySQL CDC源表创建成功");

        // ========== 创建Hudi目标表 ==========
        String createHudiSinkSQL = 
            "CREATE TABLE hudi_sink_products (\n" +
            "  product_id INT,\n" +
            "  product_name STRING,\n" +
            "  category STRING,\n" +
            "  price DECIMAL(10,2),\n" +
            "  stock INT,\n" +
            "  updated_at TIMESTAMP(3),\n" +
            "  PRIMARY KEY (product_id) NOT ENFORCED\n" +
            ") PARTITIONED BY (category)\n" +
            "WITH (\n" +
            "  'connector' = 'hudi',\n" +
            "  'path' = 'hdfs://namenode:9000/hudi/products',\n" + // 生产环境使用HDFS
            "  'table.type' = 'COPY_ON_WRITE',\n" +
            "  'write.operation' = 'upsert',\n" +
            "  'write.precombine.field' = 'updated_at',\n" + // 用于解决重复数据
            "  'hoodie.datasource.write.recordkey.field' = 'product_id',\n" +
            "  'hoodie.datasource.write.partitionpath.field' = 'category',\n" +
            "  'write.task.max.size' = '1024',\n" + // 控制文件大小
            "  'compaction.async.enabled' = 'true',\n" + // 异步压缩
            "  'compaction.trigger.strategy' = 'num_commits',\n" +
            "  'compaction.delta_commits' = '5'\n" +
            ")";

        tableEnv.executeSql(createHudiSinkSQL);
        System.out.println("Hudi目标表创建成功");

        // ========== 数据同步 ==========
        String insertSQL = 
            "INSERT INTO hudi_sink_products " +
            "SELECT product_id, product_name, category, price, stock, updated_at " +
            "FROM mysql_source_products";

        tableEnv.executeSql(insertSQL);
        System.out.println("开始同步MySQL变更数据到Hudi...");

        env.execute("MySQL CDC to Hudi - Production Ready");
    }
}

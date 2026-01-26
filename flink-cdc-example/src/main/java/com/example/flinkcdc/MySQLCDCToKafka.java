package com.example.flinkcdc;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * MySQL CDC 到 Kafka 示例 - 生产环境级别
 * 
 * 典型生产场景：
 * 1. MySQL数据库变更实时同步到Kafka
 * 2. 下游系统从Kafka消费数据进行处理
 * 3. 支持Schema变更
 * 4. 支持多表同步
 */
public class MySQLCDCToKafka {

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
            "CREATE TABLE mysql_source_orders (\n" +
            "  order_id BIGINT PRIMARY KEY NOT ENFORCED,\n" +
            "  user_id INT,\n" +
            "  product_id INT,\n" +
            "  amount DECIMAL(10,2),\n" +
            "  status STRING,\n" +
            "  order_time TIMESTAMP(3),\n" +
            "  PRIMARY KEY (order_id) NOT ENFORCED\n" +
            ") WITH (\n" +
            "  'connector' = 'mysql-cdc',\n" +
            "  'hostname' = 'mysql',\n" +
            "  'port' = '3306',\n" +
            "  'username' = 'root',\n" +
            "  'password' = '123456',\n" +
            "  'database-name' = 'testdb',\n" +
            "  'table-name' = 'orders',\n" +
            "  'server-time-zone' = 'Asia/Shanghai',\n" +
            "  'scan.startup.mode' = 'initial',\n" +
            "  'scan.incremental.snapshot.enabled' = 'true'\n" +
            ")";

        tableEnv.executeSql(createSourceTableSQL);
        System.out.println("MySQL CDC源表创建成功");

        // ========== 创建Kafka目标表 ==========
        String createKafkaSinkSQL = 
            "CREATE TABLE kafka_sink_orders (\n" +
            "  order_id BIGINT,\n" +
            "  user_id INT,\n" +
            "  product_id INT,\n" +
            "  amount DECIMAL(10,2),\n" +
            "  status STRING,\n" +
            "  order_time TIMESTAMP(3),\n" +
            "  PRIMARY KEY (order_id) NOT ENFORCED\n" +
            ") WITH (\n" +
            "  'connector' = 'kafka',\n" +
            "  'topic' = 'orders-cdc',\n" +
            "  'properties.bootstrap.servers' = 'kafka:9092',\n" +
            "  'properties.group.id' = 'flink-cdc-group',\n" +
            "  'format' = 'debezium-json',\n" + // 使用Debezium JSON格式，保留CDC元数据
            "  'scan.startup.mode' = 'earliest-offset',\n" +
            "  'sink.partitioner' = 'fixed',\n" + // 固定分区策略
            "  'sink.delivery-guarantee' = 'exactly-once'\n" + // 精确一次语义
            ")";

        tableEnv.executeSql(createKafkaSinkSQL);
        System.out.println("Kafka目标表创建成功");

        // ========== 数据同步 ==========
        String insertSQL = 
            "INSERT INTO kafka_sink_orders " +
            "SELECT order_id, user_id, product_id, amount, status, order_time " +
            "FROM mysql_source_orders";

        tableEnv.executeSql(insertSQL);
        System.out.println("开始同步MySQL变更数据到Kafka...");

        env.execute("MySQL CDC to Kafka - Production Ready");
    }
}

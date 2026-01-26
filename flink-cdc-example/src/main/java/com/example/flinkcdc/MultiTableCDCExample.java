package com.example.flinkcdc;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * 多表CDC同步示例 - 生产环境级别
 * 
 * 典型生产场景：
 * 1. 同时同步多个MySQL表
 * 2. 数据合并和关联处理
 * 3. 统一输出到Kafka
 */
public class MultiTableCDCExample {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // 生产环境配置
        env.enableCheckpointing(60000);
        env.getCheckpointConfig().setCheckpointingMode(
            org.apache.flink.streaming.api.CheckpointingMode.EXACTLY_ONCE);
        env.setParallelism(4); // 多表同步需要更高并行度
        env.setRestartStrategy(
            org.apache.flink.api.common.restartstrategy.RestartStrategies.fixedDelayRestart(3, 
                org.apache.flink.api.common.time.Time.seconds(10))
        );

        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inStreamingMode()
                .build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, settings);

        // ========== 创建多个MySQL CDC源表 ==========
        
        // 用户表
        String createUsersTableSQL = 
            "CREATE TABLE mysql_source_users (\n" +
            "  user_id INT PRIMARY KEY NOT ENFORCED,\n" +
            "  user_name STRING,\n" +
            "  email STRING,\n" +
            "  created_at TIMESTAMP(3)\n" +
            ") WITH (\n" +
            "  'connector' = 'mysql-cdc',\n" +
            "  'hostname' = 'mysql',\n" +
            "  'port' = '3306',\n" +
            "  'username' = 'root',\n" +
            "  'password' = '123456',\n" +
            "  'database-name' = 'testdb',\n" +
            "  'table-name' = 'users',\n" +
            "  'scan.startup.mode' = 'initial'\n" +
            ")";

        // 订单表
        String createOrdersTableSQL = 
            "CREATE TABLE mysql_source_orders (\n" +
            "  order_id BIGINT PRIMARY KEY NOT ENFORCED,\n" +
            "  user_id INT,\n" +
            "  amount DECIMAL(10,2),\n" +
            "  order_time TIMESTAMP(3)\n" +
            ") WITH (\n" +
            "  'connector' = 'mysql-cdc',\n" +
            "  'hostname' = 'mysql',\n" +
            "  'port' = '3306',\n" +
            "  'username' = 'root',\n" +
            "  'password' = '123456',\n" +
            "  'database-name' = 'testdb',\n" +
            "  'table-name' = 'orders',\n" +
            "  'scan.startup.mode' = 'initial'\n" +
            ")";

        tableEnv.executeSql(createUsersTableSQL);
        tableEnv.executeSql(createOrdersTableSQL);
        System.out.println("多表CDC源表创建成功");

        // ========== 创建Kafka目标表（存储关联后的数据） ==========
        String createKafkaSinkSQL = 
            "CREATE TABLE kafka_sink_joined (\n" +
            "  order_id BIGINT,\n" +
            "  user_id INT,\n" +
            "  user_name STRING,\n" +
            "  email STRING,\n" +
            "  amount DECIMAL(10,2),\n" +
            "  order_time TIMESTAMP(3)\n" +
            ") WITH (\n" +
            "  'connector' = 'kafka',\n" +
            "  'topic' = 'orders-joined',\n" +
            "  'properties.bootstrap.servers' = 'kafka:9092',\n" +
            "  'format' = 'json',\n" +
            "  'sink.delivery-guarantee' = 'exactly-once'\n" +
            ")";

        tableEnv.executeSql(createKafkaSinkSQL);
        System.out.println("Kafka目标表创建成功");

        // ========== 多表关联并同步 ==========
        String insertSQL = 
            "INSERT INTO kafka_sink_joined " +
            "SELECT " +
            "  o.order_id, " +
            "  o.user_id, " +
            "  u.user_name, " +
            "  u.email, " +
            "  o.amount, " +
            "  o.order_time " +
            "FROM mysql_source_orders o " +
            "LEFT JOIN mysql_source_users u " +
            "ON o.user_id = u.user_id";

        tableEnv.executeSql(insertSQL);
        System.out.println("开始多表CDC同步和关联处理...");

        env.execute("Multi-Table CDC Example - Production Ready");
    }
}

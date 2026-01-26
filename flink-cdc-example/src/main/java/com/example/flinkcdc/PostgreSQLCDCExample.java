package com.example.flinkcdc;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * PostgreSQL CDC 示例 - 生产环境级别
 * 
 * 功能：
 * 1. 从PostgreSQL数据库实时捕获变更数据
 * 2. 基于PostgreSQL逻辑复制（Logical Replication）
 * 3. 支持全量+增量同步
 */
public class PostgreSQLCDCExample {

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

        // ========== 创建PostgreSQL CDC源表 ==========
        // 注意：PostgreSQL需要启用逻辑复制
        // 1. 修改postgresql.conf: wal_level = logical
        // 2. 创建复制槽: SELECT * FROM pg_create_logical_replication_slot('flink_slot', 'pgoutput');
        String createSourceTableSQL = 
            "CREATE TABLE postgres_source_customers (\n" +
            "  customer_id INT PRIMARY KEY NOT ENFORCED,\n" +
            "  customer_name STRING,\n" +
            "  email STRING,\n" +
            "  phone STRING,\n" +
            "  address STRING,\n" +
            "  created_at TIMESTAMP(3),\n" +
            "  updated_at TIMESTAMP(3),\n" +
            "  PRIMARY KEY (customer_id) NOT ENFORCED\n" +
            ") WITH (\n" +
            "  'connector' = 'postgres-cdc',\n" +
            "  'hostname' = 'postgres',\n" +
            "  'port' = '5432',\n" +
            "  'username' = 'postgres',\n" +
            "  'password' = 'postgres',\n" +
            "  'database-name' = 'testdb',\n" +
            "  'schema-name' = 'public',\n" +
            "  'table-name' = 'customers',\n" +
            "  'slot.name' = 'flink_slot',\n" + // 逻辑复制槽名称
            "  'publication.name' = 'flink_publication',\n" + // 发布名称
            "  'scan.startup.mode' = 'initial',\n" +
            "  'decoding.plugin.name' = 'pgoutput',\n" + // 解码插件
            "  'heartbeat.interval.ms' = '30000'\n" +
            ")";

        tableEnv.executeSql(createSourceTableSQL);
        System.out.println("PostgreSQL CDC源表创建成功");

        // ========== 创建目标表 ==========
        String createSinkTableSQL = 
            "CREATE TABLE print_sink_customers (\n" +
            "  customer_id INT,\n" +
            "  customer_name STRING,\n" +
            "  email STRING,\n" +
            "  phone STRING,\n" +
            "  address STRING,\n" +
            "  created_at TIMESTAMP(3),\n" +
            "  updated_at TIMESTAMP(3)\n" +
            ") WITH (\n" +
            "  'connector' = 'print'\n" +
            ")";

        tableEnv.executeSql(createSinkTableSQL);
        System.out.println("目标表创建成功");

        // ========== 数据同步 ==========
        String insertSQL = 
            "INSERT INTO print_sink_customers " +
            "SELECT customer_id, customer_name, email, phone, address, created_at, updated_at " +
            "FROM postgres_source_customers";

        tableEnv.executeSql(insertSQL);
        System.out.println("开始同步PostgreSQL变更数据...");

        env.execute("PostgreSQL CDC Example - Production Ready");
    }
}

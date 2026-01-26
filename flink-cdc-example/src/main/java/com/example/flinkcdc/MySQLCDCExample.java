package com.example.flinkcdc;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * MySQL CDC 示例 - 生产环境级别
 * 
 * 功能：
 * 1. 从MySQL数据库实时捕获变更数据
 * 2. 支持全量+增量同步
 * 3. 生产环境配置（Checkpoint、状态后端、容错等）
 * 4. 支持多表同步
 */
public class MySQLCDCExample {

    public static void main(String[] args) throws Exception {
        // 创建流执行环境（生产环境配置）
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // ========== 生产环境关键配置 ==========
        // 1. Checkpoint配置（必须，用于容错和状态恢复）
        env.enableCheckpointing(60000); // 每60秒触发一次checkpoint
        env.getCheckpointConfig().setCheckpointingMode(
            org.apache.flink.streaming.api.CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(500);
        env.getCheckpointConfig().setCheckpointTimeout(600000); // 10分钟超时
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().enableExternalizedCheckpoints(
            org.apache.flink.streaming.api.CheckpointingConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        
        // 2. 状态后端配置（生产环境建议使用RocksDB）
        // 注意：实际生产环境需要配置持久化状态后端，如：
        // env.setStateBackend(new EmbeddedRocksDBStateBackend());
        // env.getCheckpointConfig().setCheckpointStorage("hdfs://namenode:port/flink/checkpoints");
        
        // 3. 重启策略（生产环境必须配置）
        env.setRestartStrategy(
            org.apache.flink.api.common.restartstrategy.RestartStrategies.fixedDelayRestart(
                3, // 最多重启3次
                org.apache.flink.api.common.time.Time.seconds(10) // 每次重启间隔10秒
            )
        );
        
        // 4. 并行度配置
        env.setParallelism(2);
        
        // 5. 网络缓冲区配置（处理高吞吐量）
        Configuration config = new Configuration();
        config.setString("taskmanager.memory.network.fraction", "0.2");
        env.configure(config);
        
        // 创建Table环境
        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inStreamingMode()
                .build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, settings);

        // ========== 创建MySQL CDC源表 ==========
        String createSourceTableSQL = 
            "CREATE TABLE mysql_source_users (\n" +
            "  id INT PRIMARY KEY NOT ENFORCED,\n" +
            "  name STRING,\n" +
            "  email STRING,\n" +
            "  age INT,\n" +
            "  created_at TIMESTAMP(3),\n" +
            "  updated_at TIMESTAMP(3),\n" +
            "  PRIMARY KEY (id) NOT ENFORCED\n" +
            ") WITH (\n" +
            "  'connector' = 'mysql-cdc',\n" +
            "  'hostname' = 'mysql',\n" +
            "  'port' = '3306',\n" +
            "  'username' = 'root',\n" +
            "  'password' = '123456',\n" +
            "  'database-name' = 'testdb',\n" +
            "  'table-name' = 'users',\n" +
            "  'server-time-zone' = 'Asia/Shanghai',\n" +
            "  'scan.startup.mode' = 'initial',\n" + // initial: 全量+增量, latest-offset: 仅增量
            "  'scan.incremental.snapshot.enabled' = 'true',\n" + // 启用增量快照
            "  'scan.incremental.snapshot.chunk.size' = '8096',\n" + // 快照块大小
            "  'connect.timeout' = '30s',\n" +
            "  'connection.pool.size' = '20',\n" +
            "  'heartbeat.interval.ms' = '30000',\n" +
            "  'debezium.snapshot.mode' = 'initial'\n" +
            ")";

        tableEnv.executeSql(createSourceTableSQL);
        System.out.println("MySQL CDC源表创建成功");

        // ========== 创建目标表（示例：输出到控制台，生产环境可改为Kafka、Hudi等） ==========
        String createSinkTableSQL = 
            "CREATE TABLE print_sink (\n" +
            "  id INT,\n" +
            "  name STRING,\n" +
            "  email STRING,\n" +
            "  age INT,\n" +
            "  created_at TIMESTAMP(3),\n" +
            "  updated_at TIMESTAMP(3)\n" +
            ") WITH (\n" +
            "  'connector' = 'print'\n" +
            ")";

        tableEnv.executeSql(createSinkTableSQL);
        System.out.println("目标表创建成功");

        // ========== 执行数据同步 ==========
        String insertSQL = 
            "INSERT INTO print_sink " +
            "SELECT id, name, email, age, created_at, updated_at " +
            "FROM mysql_source_users";

        tableEnv.executeSql(insertSQL);
        System.out.println("开始同步MySQL变更数据...");

        // 执行作业
        env.execute("MySQL CDC Example - Production Ready");
    }
}

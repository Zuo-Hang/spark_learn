package com.example.hudilearn;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.util.concurrent.TimeUnit;

/**
 * Flink + Hudi 集成示例
 * 演示：使用Flink SQL操作Hudi表
 */
public class FlinkHudiExample {

    private static final String BASE_PATH = "target/hudi/flink_example";
    private static final String TABLE_NAME = "flink_user_table";

    public static void main(String[] args) throws Exception {
        // 创建流执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(TimeUnit.SECONDS.toMillis(60));

        // 创建Table环境
        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inStreamingMode()
                .build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, settings);

        // 设置Hudi相关配置
        Configuration config = tableEnv.getConfig().getConfiguration();
        config.setString("execution.checkpointing.interval", "60s");

        try {
            // 1. 创建Hudi表
            System.out.println("=== 步骤1: 创建Hudi表 ===");
            createHudiTable(tableEnv);

            // 2. 插入数据
            System.out.println("\n=== 步骤2: 插入数据 ===");
            insertData(tableEnv);

            // 3. 查询数据
            System.out.println("\n=== 步骤3: 查询数据 ===");
            queryData(tableEnv);

            // 4. 更新数据（Upsert）
            System.out.println("\n=== 步骤4: Upsert数据 ===");
            upsertData(tableEnv);

            // 5. 查询更新后的数据
            System.out.println("\n=== 步骤5: 查询更新后的数据 ===");
            queryData(tableEnv);

            // 注意：Flink流式作业需要执行
            // env.execute("Flink Hudi Example");

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    /**
     * 创建Hudi表
     */
    private static void createHudiTable(TableEnvironment tableEnv) {
        String createTableSQL = String.format(
                "CREATE TABLE %s (\n" +
                "  user_id STRING,\n" +
                "  name STRING,\n" +
                "  age INT,\n" +
                "  amount DOUBLE,\n" +
                "  purchase_date STRING,\n" +
                "  PRIMARY KEY (user_id) NOT ENFORCED\n" +
                ") PARTITIONED BY (purchase_date)\n" +
                "WITH (\n" +
                "  'connector' = 'hudi',\n" +
                "  'path' = '%s',\n" +
                "  'table.type' = 'COPY_ON_WRITE',\n" +
                "  'write.operation' = 'upsert',\n" +
                "  'write.precombine.field' = 'user_id',\n" +
                "  'hoodie.datasource.write.recordkey.field' = 'user_id',\n" +
                "  'hoodie.datasource.write.partitionpath.field' = 'purchase_date'\n" +
                ")",
                TABLE_NAME, BASE_PATH);

        tableEnv.executeSql(createTableSQL);
        System.out.println("Hudi表创建成功: " + TABLE_NAME);
    }

    /**
     * 插入数据
     */
    private static void insertData(TableEnvironment tableEnv) {
        String insertSQL = String.format(
                "INSERT INTO %s VALUES\n" +
                "  ('user001', 'Alice', 28, 120.5, '2024-05-01'),\n" +
                "  ('user002', 'Bob', 34, 85.0, '2024-05-01'),\n" +
                "  ('user003', 'Carol', 26, 200.0, '2024-05-02')",
                TABLE_NAME);

        tableEnv.executeSql(insertSQL);
        System.out.println("数据插入完成");
    }

    /**
     * 查询数据
     */
    private static void queryData(TableEnvironment tableEnv) {
        String querySQL = String.format(
                "SELECT user_id, name, age, amount, purchase_date FROM %s ORDER BY user_id",
                TABLE_NAME);

        tableEnv.executeSql(querySQL).print();
    }

    /**
     * Upsert数据
     */
    private static void upsertData(TableEnvironment tableEnv) {
        String upsertSQL = String.format(
                "INSERT INTO %s VALUES\n" +
                "  ('user001', 'Alice', 29, 150.0, '2024-05-01'),\n" +  // 更新
                "  ('user004', 'David', 30, 95.5, '2024-05-03')",       // 插入
                TABLE_NAME);

        tableEnv.executeSql(upsertSQL);
        System.out.println("Upsert操作完成");
    }
}

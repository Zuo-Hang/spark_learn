package com.example.sparklearn;

import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Spark配置管理工具类
 * 
 * 提供生产环境配置模板和配置管理功能
 */
public class SparkConfigManager {

    private static final Logger logger = LoggerFactory.getLogger(SparkConfigManager.class);

    /**
     * 获取生产环境批处理配置
     */
    public static Map<String, String> getProductionBatchConfig() {
        Map<String, String> config = new HashMap<>();

        // 核心资源配置
        config.put("spark.executor.memory", "4g");
        config.put("spark.executor.cores", "4");
        config.put("spark.executor.instances", "10");
        config.put("spark.driver.memory", "2g");
        config.put("spark.driver.cores", "2");

        // 动态资源分配
        config.put("spark.dynamicAllocation.enabled", "true");
        config.put("spark.dynamicAllocation.minExecutors", "2");
        config.put("spark.dynamicAllocation.maxExecutors", "20");
        config.put("spark.dynamicAllocation.initialExecutors", "5");

        // 并行度配置
        config.put("spark.default.parallelism", "200");
        config.put("spark.sql.shuffle.partitions", "200");

        // 性能优化
        config.put("spark.sql.adaptive.enabled", "true");
        config.put("spark.sql.adaptive.coalescePartitions.enabled", "true");
        config.put("spark.sql.adaptive.skewJoin.enabled", "true");
        config.put("spark.sql.adaptive.localShuffleReader.enabled", "true");

        // 序列化
        config.put("spark.serializer", "org.apache.spark.serializer.KryoSerializer");
        config.put("spark.kryoserializer.buffer.max", "512m");

        // 容错
        config.put("spark.task.maxAttempts", "4");
        config.put("spark.stage.maxConsecutiveAttempts", "4");

        // 小文件处理
        config.put("spark.sql.files.maxPartitionBytes", "134217728"); // 128MB
        config.put("spark.sql.files.minPartitionNum", "1");

        // 压缩
        config.put("spark.sql.parquet.compression.codec", "snappy");
        config.put("spark.sql.orc.compression.codec", "snappy");

        return config;
    }

    /**
     * 获取生产环境流处理配置
     */
    public static Map<String, String> getProductionStreamingConfig() {
        Map<String, String> config = new HashMap<>();

        // 核心资源配置
        config.put("spark.executor.memory", "4g");
        config.put("spark.executor.cores", "4");
        config.put("spark.driver.memory", "2g");

        // 流式处理配置
        config.put("spark.sql.streaming.checkpointLocation", "hdfs://namenode:9000/checkpoints");
        config.put("spark.sql.streaming.stopGracefullyOnShutdown", "true");
        config.put("spark.sql.streaming.stopTimeout", "60s");

        // Kafka配置
        config.put("spark.sql.streaming.kafka.consumer.cache.enabled", "false");

        // 背压处理
        config.put("spark.streaming.backpressure.enabled", "true");
        config.put("spark.streaming.backpressure.initialRate", "1000");

        // 性能优化
        config.put("spark.sql.adaptive.enabled", "true");
        config.put("spark.sql.adaptive.coalescePartitions.enabled", "true");
        config.put("spark.sql.shuffle.partitions", "200");

        // 序列化
        config.put("spark.serializer", "org.apache.spark.serializer.KryoSerializer");

        // 容错
        config.put("spark.task.maxAttempts", "4");
        config.put("spark.maxRemoteBlockSizeFetchToMem", "512m");

        return config;
    }

    /**
     * 获取开发环境配置（资源较少）
     */
    public static Map<String, String> getDevelopmentConfig() {
        Map<String, String> config = new HashMap<>();

        config.put("spark.executor.memory", "1g");
        config.put("spark.executor.cores", "2");
        config.put("spark.driver.memory", "1g");
        config.put("spark.sql.shuffle.partitions", "50");
        config.put("spark.sql.adaptive.enabled", "true");

        return config;
    }

    /**
     * 应用配置到SparkSession.Builder
     */
    public static SparkSession.Builder applyConfig(SparkSession.Builder builder, 
            Map<String, String> config) {
        for (Map.Entry<String, String> entry : config.entrySet()) {
            builder.config(entry.getKey(), entry.getValue());
        }
        return builder;
    }

    /**
     * 根据环境类型获取配置
     */
    public static Map<String, String> getConfigByEnvironment(String environment) {
        switch (environment.toLowerCase()) {
            case "production":
            case "prod":
                return getProductionBatchConfig();
            case "streaming":
                return getProductionStreamingConfig();
            case "development":
            case "dev":
            default:
                return getDevelopmentConfig();
        }
    }

    /**
     * 创建生产环境SparkSession
     */
    public static SparkSession createProductionSparkSession(String appName, String environment) {
        Map<String, String> config = getConfigByEnvironment(environment);
        
        SparkSession.Builder builder = SparkSession.builder()
                .appName(appName);

        applyConfig(builder, config);

        SparkSession spark = builder.getOrCreate();
        logger.info("Created SparkSession with {} environment configuration", environment);
        
        return spark;
    }

    /**
     * 打印当前Spark配置（用于调试）
     */
    public static void printSparkConfig(SparkSession spark) {
        logger.info("=== Spark Configuration ===");
        spark.conf().getAll().forEach((key, value) -> {
            if (key.startsWith("spark.")) {
                logger.info("{} = {}", key, value);
            }
        });
    }
}

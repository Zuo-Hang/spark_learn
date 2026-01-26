package com.example.flinklearn;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.operators.DataSource;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * 生产环境级别的Flink批处理作业
 * 
 * 包含：
 * 1. 生产环境配置（资源、并行度、状态后端）
 * 2. 容错机制（重启策略、Checkpoint）
 * 3. 性能优化（广播变量、数据倾斜处理）
 * 4. 监控和日志
 */
public class ProductionBatchJob {

    private static final Logger logger = LoggerFactory.getLogger(ProductionBatchJob.class);

    public static void main(String[] args) throws Exception {
        // 从命令行参数获取配置
        String inputPath = args.length > 0 ? args[0] : "src/main/resources/data/input.txt";
        String outputPath = args.length > 1 ? args[1] : "target/output/flink_batch";

        ExecutionEnvironment env = null;
        try {
            // ========== 1. 创建生产环境级别的ExecutionEnvironment ==========
            env = createProductionExecutionEnvironment();

            logger.info("Starting production batch job");
            logger.info("Input path: {}, Output path: {}", inputPath, outputPath);

            // ========== 2. 读取数据 ==========
            DataSource<String> text = env.readTextFile(inputPath);
            logger.info("Data loaded successfully");

            // ========== 3. 数据处理（带监控） ==========
            text.map(new MonitoredMapFunction())
                    .setParallelism(4) // 设置并行度
                    .writeAsText(outputPath);

            // ========== 4. 执行作业 ==========
            logger.info("Executing batch job...");
            env.execute("Production Batch Job");

            logger.info("Production batch job completed successfully");

        } catch (Exception e) {
            logger.error("Production batch job failed", e);
            throw new RuntimeException("Job execution failed", e);
        }
    }

    /**
     * 创建生产环境级别的ExecutionEnvironment
     */
    private static ExecutionEnvironment createProductionExecutionEnvironment() {
        Configuration config = new Configuration();

        // ========== 资源配置 ==========
        // 注意：批处理环境资源配置通常在提交作业时通过命令行参数设置
        // 这里展示如何在代码中配置

        // ========== 并行度配置 ==========
        ExecutionEnvironment env = ExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4); // 设置默认并行度

        // ========== 重启策略（批处理通常不需要，但可以配置） ==========
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 最多重启3次
                Time.of(10, TimeUnit.SECONDS) // 每次重启间隔10秒
        ));

        // ========== 状态后端配置 ==========
        // 批处理通常不需要状态后端，但可以配置用于某些场景
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(
                new FileSystemCheckpointStorage("file:///tmp/flink/checkpoints")
        );

        // ========== 容错配置 ==========
        env.getCheckpointConfig().setCheckpointingMode(
                org.apache.flink.api.common.state.CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointInterval(60000); // 60秒
        env.getCheckpointConfig().setCheckpointTimeout(600000); // 10分钟
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(500);

        logger.info("Production ExecutionEnvironment created with parallelism: {}", 
                env.getParallelism());

        return env;
    }

    /**
     * 带监控的MapFunction
     */
    public static class MonitoredMapFunction extends RichMapFunction<String, String> {
        private static final Logger logger = LoggerFactory.getLogger(MonitoredMapFunction.class);
        private transient long recordCount = 0;

        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            logger.info("MapFunction opened in subtask {}", getRuntimeContext().getIndexOfThisSubtask());
        }

        @Override
        public String map(String value) throws Exception {
            recordCount++;
            if (recordCount % 1000 == 0) {
                logger.debug("Processed {} records in subtask {}", 
                        recordCount, getRuntimeContext().getIndexOfThisSubtask());
            }
            return value.toUpperCase();
        }

        @Override
        public void close() throws Exception {
            super.close();
            logger.info("MapFunction closed. Total records processed: {} in subtask {}", 
                    recordCount, getRuntimeContext().getIndexOfThisSubtask());
        }
    }
}

package com.example.flinklearn;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * Flink容错机制示例
 * 
 * 演示：
 * 1. Checkpoint配置和使用
 * 2. Savepoint创建和恢复
 * 3. 重启策略（固定延迟、指数退避、失败率）
 * 4. 状态恢复
 * 5. 精确一次语义保证
 */
public class FaultToleranceExample {

    private static final Logger logger = LoggerFactory.getLogger(FaultToleranceExample.class);

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // ========== 1. Checkpoint配置 ==========
        configureCheckpoint(env);

        // ========== 2. 重启策略配置 ==========
        configureRestartStrategy(env);

        // ========== 3. 状态后端配置 ==========
        configureStateBackend(env);

        // ========== 4. 示例数据流 ==========
        DataStream<String> source = env.addSource(new FaultTolerantSource());

        source.print();

        // ========== 5. 执行作业 ==========
        logger.info("Executing fault tolerance example...");
        env.execute("Fault Tolerance Example");
    }

    /**
     * 配置Checkpoint
     */
    private static void configureCheckpoint(StreamExecutionEnvironment env) {
        logger.info("=== Checkpoint配置 ===");

        // 启用Checkpoint（必须，用于容错）
        env.enableCheckpointing(60000); // 每60秒触发一次

        // Checkpoint模式
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);

        // Checkpoint超时
        env.getCheckpointConfig().setCheckpointTimeout(600000); // 10分钟

        // 最小暂停间隔（避免checkpoint重叠）
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(500);

        // 最大并发checkpoint
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);

        // 外部化checkpoint（用于作业恢复）
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                org.apache.flink.streaming.api.CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // 容忍checkpoint失败次数
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);

        logger.info("Checkpoint configured:");
        logger.info("  Interval: 60s");
        logger.info("  Mode: EXACTLY_ONCE");
        logger.info("  Timeout: 10min");
    }

    /**
     * 配置重启策略
     */
    private static void configureRestartStrategy(StreamExecutionEnvironment env) {
        logger.info("=== 重启策略配置 ===");

        // 策略1：固定延迟重启（推荐用于大多数场景）
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 最多重启3次
                Time.of(10, TimeUnit.SECONDS) // 每次重启间隔10秒
        ));

        // 策略2：指数退避重启（适合需要逐渐增加重启间隔的场景）
        // env.setRestartStrategy(RestartStrategies.exponentialDelayRestart(
        //         Time.of(1, TimeUnit.SECONDS), // 初始延迟
        //         Time.of(60, TimeUnit.SECONDS), // 最大延迟
        //         2.0, // 指数因子
        //         Time.of(10, TimeUnit.SECONDS), // 重置间隔
        //         0.1 // 抖动因子
        // ));

        // 策略3：失败率重启（适合需要限制失败率的场景）
        // env.setRestartStrategy(RestartStrategies.failureRateRestart(
        //         3, // 时间窗口内最大失败次数
        //         Time.of(5, TimeUnit.MINUTES), // 时间窗口
        //         Time.of(10, TimeUnit.SECONDS) // 重启间隔
        // ));

        // 策略4：不重启（用于测试或不需要容错的场景）
        // env.setRestartStrategy(RestartStrategies.noRestart());

        logger.info("Restart strategy: Fixed delay (3 attempts, 10s interval)");
    }

    /**
     * 配置状态后端
     */
    private static void configureStateBackend(StreamExecutionEnvironment env) {
        logger.info("=== 状态后端配置 ===");

        // HashMapStateBackend（适合小状态）
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(
                new FileSystemCheckpointStorage("file:///tmp/flink/checkpoints"));

        // RocksDBStateBackend（适合大状态，生产环境推荐）
        // env.setStateBackend(new EmbeddedRocksDBStateBackend());
        // env.getCheckpointConfig().setCheckpointStorage(
        //         new FileSystemCheckpointStorage("hdfs://namenode:9000/flink/checkpoints"));

        logger.info("State backend: HashMapStateBackend");
        logger.info("Checkpoint storage: file:///tmp/flink/checkpoints");
    }

    /**
     * 容错数据源（模拟可能失败的数据源）
     */
    public static class FaultTolerantSource implements SourceFunction<String> {
        private static final Logger logger = LoggerFactory.getLogger(FaultTolerantSource.class);
        private volatile boolean isRunning = true;
        private int count = 0;

        @Override
        public void run(SourceContext<String> ctx) throws Exception {
            while (isRunning && count < 100) {
                // 模拟数据生成
                String data = "Event-" + count;
                ctx.collect(data);
                count++;

                // 模拟偶发故障（每20条记录失败一次）
                if (count % 20 == 0) {
                    logger.warn("Simulating failure at count: {}", count);
                    throw new RuntimeException("Simulated failure");
                }

                Thread.sleep(100);
            }
        }

        @Override
        public void cancel() {
            isRunning = false;
        }
    }

    /**
     * Savepoint操作示例（需要在命令行执行）
     * 
     * 创建Savepoint：
     * flink savepoint <jobId> <savepointPath>
     * 
     * 从Savepoint恢复：
     * flink run -s <savepointPath> -c com.example.flinklearn.FaultToleranceExample <jar>
     * 
     * 取消作业并创建Savepoint：
     * flink cancel -s <savepointPath> <jobId>
     */
    public static void demonstrateSavepoint() {
        logger.info("=== Savepoint操作 ===");
        logger.info("创建Savepoint: flink savepoint <jobId> <savepointPath>");
        logger.info("从Savepoint恢复: flink run -s <savepointPath> -c <mainClass> <jar>");
        logger.info("取消并创建Savepoint: flink cancel -s <savepointPath> <jobId>");
    }
}

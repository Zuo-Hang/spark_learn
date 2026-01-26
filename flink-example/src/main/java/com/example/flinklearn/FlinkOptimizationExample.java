package com.example.flinklearn;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Flink性能优化示例
 * 
 * 演示：
 * 1. 状态后端选择（HashMap、RocksDB）
 * 2. 背压处理
 * 3. 并行度优化
 * 4. 资源优化（内存、网络）
 * 5. 数据倾斜处理
 * 6. Checkpoint优化
 */
public class FlinkOptimizationExample {

    private static final Logger logger = LoggerFactory.getLogger(FlinkOptimizationExample.class);

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // ========== 1. 状态后端优化 ==========
        optimizeStateBackend(env);

        // ========== 2. 并行度优化 ==========
        optimizeParallelism(env);

        // ========== 3. 背压处理 ==========
        optimizeBackpressure(env);

        // ========== 4. 资源优化 ==========
        optimizeResources(env);

        // ========== 5. Checkpoint优化 ==========
        optimizeCheckpoint(env);

        // 示例数据流
        DataStream<String> source = env.fromElements("data1", "data2", "data3");

        // 处理
        source.map(new OptimizedMapFunction())
                .setParallelism(4)
                .addSink(new OptimizedSinkFunction());

        env.execute("Flink Optimization Example");
    }

    /**
     * 1. 状态后端优化
     */
    private static void optimizeStateBackend(StreamExecutionEnvironment env) {
        logger.info("=== 状态后端优化 ===");

        // 方案1：HashMapStateBackend（适合小状态，< 100MB）
        // 优点：快速，低延迟
        // 缺点：受JVM堆内存限制
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(
                new FileSystemCheckpointStorage("file:///tmp/flink/checkpoints"));

        // 方案2：RocksDBStateBackend（适合大状态，> 100MB）
        // 优点：支持大状态，不受JVM堆内存限制
        // 缺点：性能略低于HashMap
        // env.setStateBackend(new EmbeddedRocksDBStateBackend());
        // env.getCheckpointConfig().setCheckpointStorage(
        //         new FileSystemCheckpointStorage("hdfs://namenode:9000/flink/checkpoints"));

        logger.info("State backend: HashMapStateBackend (for small state)");
    }

    /**
     * 2. 并行度优化
     */
    private static void optimizeParallelism(StreamExecutionEnvironment env) {
        logger.info("=== 并行度优化 ===");

        // 设置全局并行度
        env.setParallelism(4);

        // 根据数据源特性设置并行度
        // - Kafka分区数：通常设置为Kafka分区数
        // - CPU核心数：建议设置为CPU核心数的1-2倍
        // - 数据量：根据数据量动态调整

        // 为特定算子设置并行度
        // stream.map(...).setParallelism(8);

        logger.info("Default parallelism: {}", env.getParallelism());
        logger.info("建议：并行度 = Kafka分区数 或 CPU核心数 * 1-2");
    }

    /**
     * 3. 背压处理
     */
    private static void optimizeBackpressure(StreamExecutionEnvironment env) {
        logger.info("=== 背压处理 ===");

        // Flink自动处理背压，但可以优化：
        // 1. 调整缓冲区大小
        env.setBufferTimeout(100); // 毫秒

        // 2. 调整网络缓冲区
        env.getConfig().setNetworkBufferTimeout(100);

        // 3. 优化算子性能（减少处理时间）
        // - 使用异步I/O
        // - 优化序列化
        // - 减少状态访问

        logger.info("Backpressure handling: automatic (Flink handles it)");
        logger.info("Buffer timeout: 100ms");
    }

    /**
     * 4. 资源优化
     */
    private static void optimizeResources(StreamExecutionEnvironment env) {
        logger.info("=== 资源优化 ===");

        Configuration config = new Configuration();

        // TaskManager内存配置（通常在flink-conf.yaml或提交时设置）
        // taskmanager.memory.process.size: 4096m
        // taskmanager.memory.flink.size: 3072m
        // taskmanager.memory.managed.fraction: 0.4

        // 网络内存配置
        config.set(TaskManagerOptions.NETWORK_MEMORY_FRACTION, 0.2f);
        config.set(TaskManagerOptions.NETWORK_MEMORY_MIN, MemorySize.parse("64mb"));
        config.set(TaskManagerOptions.NETWORK_MEMORY_MAX, MemorySize.parse("1gb"));

        env.configure(config);

        logger.info("Resource optimization configured");
    }

    /**
     * 5. Checkpoint优化
     */
    private static void optimizeCheckpoint(StreamExecutionEnvironment env) {
        logger.info("=== Checkpoint优化 ===");

        // 1. Checkpoint间隔（根据业务需求调整）
        env.enableCheckpointing(60000); // 60秒（平衡性能和容错）

        // 2. Checkpoint超时
        env.getCheckpointConfig().setCheckpointTimeout(600000); // 10分钟

        // 3. 最小暂停间隔（避免checkpoint重叠）
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(500);

        // 4. 最大并发checkpoint
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);

        // 5. 外部化checkpoint（用于作业恢复）
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                org.apache.flink.streaming.api.CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // 6. 增量checkpoint（RocksDB状态后端）
        // env.getCheckpointConfig().enableUnalignedCheckpoints();

        logger.info("Checkpoint interval: 60s");
        logger.info("Checkpoint timeout: 10min");
    }

    /**
     * 优化的MapFunction
     */
    public static class OptimizedMapFunction extends RichMapFunction<String, String> {
        private transient ValueState<String> state;

        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            ValueStateDescriptor<String> descriptor = new ValueStateDescriptor<>(
                    "my-state",
                    TypeInformation.of(String.class)
            );
            state = getRuntimeContext().getState(descriptor);
        }

        @Override
        public String map(String value) throws Exception {
            // 优化：减少状态访问
            String current = state.value();
            if (current == null) {
                state.update(value);
                return value;
            }
            return current;
        }
    }

    /**
     * 优化的SinkFunction
     */
    public static class OptimizedSinkFunction extends RichSinkFunction<String> {
        @Override
        public void invoke(String value, Context context) throws Exception {
            // 优化：批量写入、异步写入
            System.out.println("Output: " + value);
        }
    }
}

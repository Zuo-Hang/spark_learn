package com.example.flinklearn;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * 生产环境级别的Flink流处理作业
 * 
 * 包含：
 * 1. Kafka集成（消费和写入）
 * 2. 状态管理（ValueState、窗口状态）
 * 3. 容错机制（Checkpoint、Watermark、重启策略）
 * 4. 性能优化（背压处理、并行度调整）
 * 5. 监控和日志
 */
public class ProductionStreamingJob {

    private static final Logger logger = LoggerFactory.getLogger(ProductionStreamingJob.class);

    public static void main(String[] args) throws Exception {
        // 从命令行参数获取配置
        String kafkaBootstrapServers = args.length > 0 ? args[0] : "localhost:9092";
        String inputTopic = args.length > 1 ? args[1] : "purchase-events";
        String outputTopic = args.length > 2 ? args[2] : "purchase-aggregated";
        String checkpointPath = args.length > 3 ? args[3] : "file:///tmp/flink/checkpoints";

        StreamExecutionEnvironment env = null;
        try {
            // ========== 1. 创建生产环境级别的StreamExecutionEnvironment ==========
            env = createProductionStreamExecutionEnvironment(checkpointPath);

            logger.info("Starting production streaming job");
            logger.info("Kafka servers: {}, Input topic: {}, Output topic: {}", 
                    kafkaBootstrapServers, inputTopic, outputTopic);

            // ========== 2. 从Kafka读取数据 ==========
            DataStream<String> kafkaStream = readFromKafka(env, kafkaBootstrapServers, inputTopic);

            // ========== 3. 数据解析和转换 ==========
            DataStream<PurchaseEvent> purchaseStream = kafkaStream
                    .map(new PurchaseEventParser())
                    .filter(event -> event != null);

            // ========== 4. 数据处理（带状态） ==========
            DataStream<Tuple2<String, Double>> processedStream = processWithState(purchaseStream);

            // ========== 5. 窗口聚合 ==========
            DataStream<WindowedResult> aggregatedStream = aggregateWithWindow(processedStream);

            // ========== 6. 写入Kafka（示例：输出到控制台） ==========
            aggregatedStream.print();

            // ========== 6. 执行作业 ==========
            logger.info("Executing streaming job...");
            env.execute("Production Streaming Job");

        } catch (Exception e) {
            logger.error("Production streaming job failed", e);
            throw new RuntimeException("Streaming job execution failed", e);
        }
    }

    /**
     * 创建生产环境级别的StreamExecutionEnvironment
     */
    private static StreamExecutionEnvironment createProductionStreamExecutionEnvironment(String checkpointPath) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // ========== Checkpoint配置（必须，用于容错） ==========
        env.enableCheckpointing(60000); // 每60秒触发一次checkpoint
        env.getCheckpointConfig().setCheckpointingMode(
                org.apache.flink.streaming.api.CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(600000); // 10分钟超时
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(500);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                org.apache.flink.streaming.api.CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // ========== 状态后端配置 ==========
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(
                new FileSystemCheckpointStorage(checkpointPath));

        // ========== 重启策略 ==========
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 最多重启3次
                Time.of(10, TimeUnit.SECONDS) // 每次重启间隔10秒
        ));

        // ========== 并行度配置 ==========
        env.setParallelism(4);

        // ========== 背压处理 ==========
        // Flink自动处理背压，但可以配置相关参数
        env.setBufferTimeout(100); // 缓冲区超时

        // ========== 网络配置 ==========
        env.getConfig().setNetworkBufferTimeout(100);

        logger.info("Production StreamExecutionEnvironment created");
        logger.info("Checkpoint interval: 60s, Parallelism: {}", env.getParallelism());

        return env;
    }

    /**
     * 从Kafka读取数据
     */
    private static DataStream<String> readFromKafka(
            StreamExecutionEnvironment env, String bootstrapServers, String topic) {

        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers", bootstrapServers);
        kafkaProps.setProperty("group.id", "flink-consumer-group");
        kafkaProps.setProperty("auto.offset.reset", "latest");
        kafkaProps.setProperty("enable.auto.commit", "false"); // Flink管理offset

        FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>(
                topic,
                new SimpleStringSchema(),
                kafkaProps
        );

        // 设置从最新offset开始（生产环境可能需要从earliest或指定offset）
        kafkaConsumer.setStartFromLatest();

        return env.addSource(kafkaConsumer).name("Kafka Source");
    }

    /**
     * 带状态的数据处理
     */
    private static DataStream<Tuple2<String, Double>> processWithState(
            DataStream<PurchaseEvent> purchaseStream) {

        return purchaseStream
                .keyBy(PurchaseEvent::getUserId)
                .flatMap(new StatefulProcessor())
                .setParallelism(4);
    }

    /**
     * 窗口聚合
     */
    private static DataStream<WindowedResult> aggregateWithWindow(
            DataStream<Tuple2<String, Double>> processedStream) {

        return processedStream
                .keyBy(0) // 按用户ID分组
                .window(TumblingEventTimeWindows.of(Time.minutes(5)))
                .apply(new WindowAggregateFunction())
                .setParallelism(4);
    }

    /**
     * 购买事件解析器
     */
    public static class PurchaseEventParser implements MapFunction<String, PurchaseEvent> {
        @Override
        public PurchaseEvent map(String value) throws Exception {
            try {
                // 简单解析：格式 "userId,amount,timestamp"
                String[] parts = value.split(",");
                if (parts.length >= 3) {
                    return new PurchaseEvent(
                            parts[0],
                            Double.parseDouble(parts[1]),
                            Long.parseLong(parts[2])
                    );
                }
            } catch (Exception e) {
                logger.warn("Failed to parse purchase event: {}", value, e);
            }
            return null;
        }
    }

    /**
     * 带状态的处理器
     */
    public static class StatefulProcessor extends RichFlatMapFunction<PurchaseEvent, Tuple2<String, Double>> {
        private static final Logger logger = LoggerFactory.getLogger(StatefulProcessor.class);
        private transient ValueState<Double> totalAmountState;

        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            ValueStateDescriptor<Double> descriptor = new ValueStateDescriptor<>(
                    "total-amount",
                    TypeInformation.of(Double.class)
            );
            totalAmountState = getRuntimeContext().getState(descriptor);
            logger.info("StatefulProcessor opened in subtask {}", 
                    getRuntimeContext().getIndexOfThisSubtask());
        }

        @Override
        public void flatMap(PurchaseEvent event, Collector<Tuple2<String, Double>> out) throws Exception {
            Double currentTotal = totalAmountState.value();
            if (currentTotal == null) {
                currentTotal = 0.0;
            }
            currentTotal += event.getAmount();
            totalAmountState.update(currentTotal);

            out.collect(new Tuple2<>(event.getUserId(), currentTotal));
        }
    }

    /**
     * 窗口聚合函数
     */
    public static class WindowAggregateFunction 
            implements WindowFunction<Tuple2<String, Double>, WindowedResult, String, TimeWindow> {

        @Override
        public void apply(String key, TimeWindow window, 
                Iterable<Tuple2<String, Double>> values, 
                Collector<WindowedResult> out) throws Exception {
            double sum = 0.0;
            int count = 0;
            for (Tuple2<String, Double> value : values) {
                sum += value.f1;
                count++;
            }
            out.collect(new WindowedResult(key, window.getStart(), window.getEnd(), sum, count));
        }
    }

    /**
     * 购买事件POJO
     */
    public static class PurchaseEvent {
        private String userId;
        private Double amount;
        private Long timestamp;

        public PurchaseEvent() {}

        public PurchaseEvent(String userId, Double amount, Long timestamp) {
            this.userId = userId;
            this.amount = amount;
            this.timestamp = timestamp;
        }

        public String getUserId() { return userId; }
        public void setUserId(String userId) { this.userId = userId; }
        public Double getAmount() { return amount; }
        public void setAmount(Double amount) { this.amount = amount; }
        public Long getTimestamp() { return timestamp; }
        public void setTimestamp(Long timestamp) { this.timestamp = timestamp; }
    }

    /**
     * 窗口结果POJO
     */
    public static class WindowedResult {
        private String userId;
        private Long windowStart;
        private Long windowEnd;
        private Double totalAmount;
        private Integer count;

        public WindowedResult() {}

        public WindowedResult(String userId, Long windowStart, Long windowEnd, 
                Double totalAmount, Integer count) {
            this.userId = userId;
            this.windowStart = windowStart;
            this.windowEnd = windowEnd;
            this.totalAmount = totalAmount;
            this.count = count;
        }

        // Getters and setters
        public String getUserId() { return userId; }
        public void setUserId(String userId) { this.userId = userId; }
        public Long getWindowStart() { return windowStart; }
        public void setWindowStart(Long windowStart) { this.windowStart = windowStart; }
        public Long getWindowEnd() { return windowEnd; }
        public void setWindowEnd(Long windowEnd) { this.windowEnd = windowEnd; }
        public Double getTotalAmount() { return totalAmount; }
        public void setTotalAmount(Double totalAmount) { this.totalAmount = totalAmount; }
        public Integer getCount() { return count; }
        public void setCount(Integer count) { this.count = count; }

        @Override
        public String toString() {
            return String.format("WindowedResult{userId='%s', window=[%d-%d], totalAmount=%.2f, count=%d}",
                    userId, windowStart, windowEnd, totalAmount, count);
        }
    }
}

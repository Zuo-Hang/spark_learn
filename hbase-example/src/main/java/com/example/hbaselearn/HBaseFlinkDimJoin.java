package com.example.hbaselearn;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;

/**
 * HBase + Flink 维表 join 示例
 *
 * 演示：
 * 1. 主 stream：事件流（如订单流，包含 userId、eventId、amount）
 * 2. 维表：HBase 中存放用户信息（userId -> name, level）
 * 3. 使用 Async I/O 查询 HBase，将维表属性 join 到主流，避免同步阻塞
 *
 * 适用场景：实时流中按 key 补全维表属性（用户、商品、地域等），面试常问的「Flink 维表 join」方案之一。
 */
public class HBaseFlinkDimJoin {

    private static final String DIM_TABLE = "user_dim";
    private static final String CF = "info";

    public static void main(String[] args) throws Exception {
        String zkQuorum = args.length > 0 ? args[0] : "localhost";
        String zkPort = args.length > 1 ? args[1] : "2181";

        // 初始化维表 user_dim（若不存在则创建并写入示例数据，便于直接运行）
        initUserDimTable(zkQuorum, zkPort);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 模拟主流： (userId, eventId, amount)
        DataStream<OrderEvent> mainStream = env.fromElements(
                new OrderEvent("user001", "evt_1", 100.0),
                new OrderEvent("user002", "evt_2", 200.0),
                new OrderEvent("user001", "evt_3", 50.0)
        );

        // 维表 join：Async I/O 查 HBase
        org.apache.hadoop.conf.Configuration hbaseConf = HBaseConfiguration.create();
        hbaseConf.set("hbase.zookeeper.quorum", zkQuorum);
        hbaseConf.set("hbase.zookeeper.property.clientPort", zkPort);

        DataStream<EnrichedOrder> enriched = AsyncDataStream.unorderedWait(
                mainStream,
                new HBaseDimAsyncFunction(hbaseConf),
                2000,
                TimeUnit.MILLISECONDS,
                10
        );

        enriched.print();

        env.execute("HBase Flink Dim Join");
    }

    /** 确保维表 user_dim 存在并写入示例用户，便于本地运行 */
    private static void initUserDimTable(String zkQuorum, String zkPort) throws Exception {
        org.apache.hadoop.conf.Configuration conf = HBaseConfiguration.create();
        conf.set("hbase.zookeeper.quorum", zkQuorum);
        conf.set("hbase.zookeeper.property.clientPort", zkPort);
        try (Connection conn = ConnectionFactory.createConnection(conf);
             Admin admin = conn.getAdmin()) {
            TableName name = TableName.valueOf(DIM_TABLE);
            if (!admin.tableExists(name)) {
                admin.createTable(org.apache.hadoop.hbase.client.TableDescriptorBuilder.newBuilder(name)
                        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes(CF)).build()).build());
            }
            try (Table table = conn.getTable(name)) {
                Put p1 = new Put(Bytes.toBytes("user001"));
                p1.addColumn(Bytes.toBytes(CF), Bytes.toBytes("name"), Bytes.toBytes("Alice"));
                p1.addColumn(Bytes.toBytes(CF), Bytes.toBytes("level"), Bytes.toBytes("VIP"));
                Put p2 = new Put(Bytes.toBytes("user002"));
                p2.addColumn(Bytes.toBytes(CF), Bytes.toBytes("name"), Bytes.toBytes("Bob"));
                p2.addColumn(Bytes.toBytes(CF), Bytes.toBytes("level"), Bytes.toBytes("NORMAL"));
                table.put(p1);
                table.put(p2);
            }
        }
    }

    /** 主流的订单事件 */
    public static class OrderEvent {
        public String userId;
        public String eventId;
        public double amount;

        public OrderEvent() {}

        public OrderEvent(String userId, String eventId, double amount) {
            this.userId = userId;
            this.eventId = eventId;
            this.amount = amount;
        }

        @Override
        public String toString() {
            return "OrderEvent{" + "userId='" + userId + "', eventId='" + eventId + "', amount=" + amount + "}";
        }
    }

    /** 带上维表字段后的结果 */
    public static class EnrichedOrder {
        public String userId;
        public String eventId;
        public double amount;
        public String userName;
        public String userLevel;

        public EnrichedOrder() {}

        public EnrichedOrder(String userId, String eventId, double amount, String userName, String userLevel) {
            this.userId = userId;
            this.eventId = eventId;
            this.amount = amount;
            this.userName = userName;
            this.userLevel = userLevel;
        }

        @Override
        public String toString() {
            return "EnrichedOrder{userId='" + userId + "', eventId='" + eventId + "', amount=" + amount
                    + ", userName='" + userName + "', userLevel='" + userLevel + "'}";
        }
    }

    /** 异步查 HBase 维表，补全 userName、userLevel */
    private static class HBaseDimAsyncFunction extends RichAsyncFunction<OrderEvent, EnrichedOrder> {
        private final org.apache.hadoop.conf.Configuration hbaseConf;
        private transient Connection connection;
        private transient Table table;

        HBaseDimAsyncFunction(org.apache.hadoop.conf.Configuration hbaseConf) {
            this.hbaseConf = hbaseConf;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            connection = ConnectionFactory.createConnection(hbaseConf);
            table = connection.getTable(TableName.valueOf(DIM_TABLE));
        }

        @Override
        public void close() throws Exception {
            if (table != null) table.close();
            if (connection != null) connection.close();
            super.close();
        }

        @Override
        public void asyncInvoke(OrderEvent event, ResultFuture<EnrichedOrder> resultFuture) {
            try {
                Get get = new Get(Bytes.toBytes(event.userId));
                get.addFamily(Bytes.toBytes(CF));
                Result result = table.get(get);
                String userName = result.isEmpty() ? "UNKNOWN" : Bytes.toString(result.getValue(Bytes.toBytes(CF), Bytes.toBytes("name")));
                String userLevel = result.isEmpty() ? "L0" : Bytes.toString(result.getValue(Bytes.toBytes(CF), Bytes.toBytes("level")));
                if (userName == null) userName = "UNKNOWN";
                if (userLevel == null) userLevel = "L0";
                EnrichedOrder enriched = new EnrichedOrder(event.userId, event.eventId, event.amount, userName, userLevel);
                resultFuture.complete(Collections.singleton(enriched));
            } catch (Exception e) {
                resultFuture.completeExceptionally(e);
            }
        }
    }
}

package com.example.hbaselearn;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * HBase 二级索引示例
 *
 * 场景：主表按 orderId 作为 rowkey，但查询需要按 userId 查订单（HBase 仅支持按 rowkey/range 高效查询）。
 * 做法：维护一张索引表，rowkey = userId + orderId，写入主表时同步写索引表；按 userId 查询时先 scan 索引表拿到 orderId 列表，再 batch get 主表。
 *
 * 面试常问：二级索引实现方式、与 Phoenix 的区别、协处理器如何做同步更新（本示例为应用层双写，协处理器可实现服务端自动维护索引）。
 */
public class SecondaryIndexExample {

    private static final String MAIN_TABLE = "orders";
    private static final String INDEX_TABLE = "orders_by_user";
    private static final String CF_MAIN = "o";
    private static final String CF_INDEX = "i";

    public static void main(String[] args) throws IOException {
        Configuration config = HBaseConfiguration.create();
        config.set("hbase.zookeeper.quorum", args.length > 0 ? args[0] : "localhost");
        config.set("hbase.zookeeper.property.clientPort", args.length > 1 ? args[1] : "2181");

        try (Connection conn = ConnectionFactory.createConnection(config);
             Admin admin = conn.getAdmin()) {

            createTablesIfNotExist(admin);
            insertOrderWithIndex(conn, "order_1", "user_100", 99.9);
            insertOrderWithIndex(conn, "order_2", "user_100", 199.0);
            insertOrderWithIndex(conn, "order_3", "user_200", 50.0);

            System.out.println("--- 按 userId 查询：user_100 的订单 ---");
            List<Order> orders = queryOrdersByUserId(conn, "user_100");
            orders.forEach(o -> System.out.println("  " + o));

            System.out.println("--- 按 userId 查询：user_200 的订单 ---");
            queryOrdersByUserId(conn, "user_200").forEach(o -> System.out.println("  " + o));
        }
    }

    private static void createTablesIfNotExist(Admin admin) throws IOException {
        TableName mainName = TableName.valueOf(MAIN_TABLE);
        TableName indexName = TableName.valueOf(INDEX_TABLE);
        if (!admin.tableExists(mainName)) {
            admin.createTable(org.apache.hadoop.hbase.client.TableDescriptorBuilder.newBuilder(mainName)
                    .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes(CF_MAIN)).build()).build());
            System.out.println("主表 " + MAIN_TABLE + " 已创建");
        }
        if (!admin.tableExists(indexName)) {
            admin.createTable(org.apache.hadoop.hbase.client.TableDescriptorBuilder.newBuilder(indexName)
                    .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes(CF_INDEX)).build()).build());
            System.out.println("索引表 " + INDEX_TABLE + " 已创建");
        }
    }

    /**
     * 写入订单时同时写主表和索引表（应用层双写，保证“按 userId 查”可用）
     * 主表 rowkey = orderId；索引表 rowkey = userId + "_" + orderId，便于按 userId 前缀 scan
     */
    private static void insertOrderWithIndex(Connection conn, String orderId, String userId, double amount) throws IOException {
        Table mainTable = conn.getTable(TableName.valueOf(MAIN_TABLE));
        Table indexTable = conn.getTable(TableName.valueOf(INDEX_TABLE));
        try {
            Put mainPut = new Put(Bytes.toBytes(orderId));
            mainPut.addColumn(Bytes.toBytes(CF_MAIN), Bytes.toBytes("userId"), Bytes.toBytes(userId));
            mainPut.addColumn(Bytes.toBytes(CF_MAIN), Bytes.toBytes("amount"), Bytes.toBytes(String.valueOf(amount)));
            mainTable.put(mainPut);

            String indexRowKey = userId + "_" + orderId;
            Put indexPut = new Put(Bytes.toBytes(indexRowKey));
            indexPut.addColumn(Bytes.toBytes(CF_INDEX), Bytes.toBytes("orderId"), Bytes.toBytes(orderId));
            indexTable.put(indexPut);

            System.out.println("已写入订单: " + orderId + ", userId=" + userId + ", amount=" + amount);
        } finally {
            mainTable.close();
            indexTable.close();
        }
    }

    /**
     * 按 userId 查询订单：先 scan 索引表（前缀 userId_），再按 orderId batch get 主表
     */
    private static List<Order> queryOrdersByUserId(Connection conn, String userId) throws IOException {
        List<String> orderIds = new ArrayList<>();
        try (Table indexTable = conn.getTable(TableName.valueOf(INDEX_TABLE))) {
            Scan scan = new Scan();
            byte[] prefix = Bytes.toBytes(userId + "_");
            scan.withStartRow(prefix);
            // 前缀扫描：stopRow 为前缀最后字节 +1，使 [startRow, stopRow) 覆盖所有 prefix 开头的 row
            byte[] stopRow = prefix.clone();
            if (stopRow.length > 0) {
                stopRow[stopRow.length - 1]++;
            }
            scan.withStopRow(stopRow);
            try (ResultScanner scanner = indexTable.getScanner(scan)) {
                for (Result r : scanner) {
                    String orderId = Bytes.toString(r.getValue(Bytes.toBytes(CF_INDEX), Bytes.toBytes("orderId")));
                    if (orderId != null) orderIds.add(orderId);
                }
            }
        }
        if (orderIds.isEmpty()) return new ArrayList<>();

        List<Order> result = new ArrayList<>();
        try (Table mainTable = conn.getTable(TableName.valueOf(MAIN_TABLE))) {
            List<Get> gets = new ArrayList<>();
            for (String orderId : orderIds) gets.add(new Get(Bytes.toBytes(orderId)));
            Result[] results = mainTable.get(gets);
            for (int i = 0; i < results.length; i++) {
                Result r = results[i];
                if (r.isEmpty()) continue;
                String oid = orderIds.get(i);
                String uid = Bytes.toString(r.getValue(Bytes.toBytes(CF_MAIN), Bytes.toBytes("userId")));
                String amt = Bytes.toString(r.getValue(Bytes.toBytes(CF_MAIN), Bytes.toBytes("amount")));
                result.add(new Order(oid, uid, amt == null ? 0 : Double.parseDouble(amt)));
            }
        }
        return result;
    }

    private static class Order {
        final String orderId;
        final String userId;
        final double amount;

        Order(String orderId, String userId, double amount) {
            this.orderId = orderId;
            this.userId = userId;
            this.amount = amount;
        }

        @Override
        public String toString() {
            return "Order{orderId='" + orderId + "', userId='" + userId + "', amount=" + amount + "}";
        }
    }
}

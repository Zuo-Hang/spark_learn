package com.example.hbaselearn;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;

/**
 * HBase 基础操作示例
 * 演示表的创建、数据插入、查询等操作
 */
public class BasicOperations {

    private static final String TABLE_NAME = "user_table";
    private static final String CF_INFO = "info";
    private static final String CF_DATA = "data";

    public static void main(String[] args) throws IOException {
        // 创建HBase配置
        Configuration config = HBaseConfiguration.create();
        // 本地模式配置
        config.set("hbase.zookeeper.quorum", "localhost");
        config.set("hbase.zookeeper.property.clientPort", "2181");

        try (Connection connection = ConnectionFactory.createConnection(config);
             Admin admin = connection.getAdmin()) {

            // 创建表
            createTable(admin);

            // 插入数据
            insertData(connection);

            // 查询数据
            queryData(connection);

            // 扫描数据
            scanData(connection);

            // 删除表（可选）
            // deleteTable(admin);
        }
    }

    private static void createTable(Admin admin) throws IOException {
        TableName tableName = TableName.valueOf(TABLE_NAME);
        if (admin.tableExists(tableName)) {
            System.out.println("表 " + TABLE_NAME + " 已存在");
            return;
        }

        TableDescriptorBuilder tableDescriptor = TableDescriptorBuilder.newBuilder(tableName);
        ColumnFamilyDescriptorBuilder cfInfo = ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes(CF_INFO));
        ColumnFamilyDescriptorBuilder cfData = ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes(CF_DATA));
        
        tableDescriptor.setColumnFamily(cfInfo.build());
        tableDescriptor.setColumnFamily(cfData.build());

        admin.createTable(tableDescriptor.build());
        System.out.println("表 " + TABLE_NAME + " 创建成功");
    }

    private static void insertData(Connection connection) throws IOException {
        Table table = connection.getTable(TableName.valueOf(TABLE_NAME));

        // 插入用户1
        Put put1 = new Put(Bytes.toBytes("user001"));
        put1.addColumn(Bytes.toBytes(CF_INFO), Bytes.toBytes("name"), Bytes.toBytes("Alice"));
        put1.addColumn(Bytes.toBytes(CF_INFO), Bytes.toBytes("age"), Bytes.toBytes("28"));
        put1.addColumn(Bytes.toBytes(CF_DATA), Bytes.toBytes("score"), Bytes.toBytes("95"));
        table.put(put1);

        // 插入用户2
        Put put2 = new Put(Bytes.toBytes("user002"));
        put2.addColumn(Bytes.toBytes(CF_INFO), Bytes.toBytes("name"), Bytes.toBytes("Bob"));
        put2.addColumn(Bytes.toBytes(CF_INFO), Bytes.toBytes("age"), Bytes.toBytes("34"));
        put2.addColumn(Bytes.toBytes(CF_DATA), Bytes.toBytes("score"), Bytes.toBytes("88"));
        table.put(put2);

        System.out.println("数据插入成功");
        table.close();
    }

    private static void queryData(Connection connection) throws IOException {
        Table table = connection.getTable(TableName.valueOf(TABLE_NAME));

        Get get = new Get(Bytes.toBytes("user001"));
        Result result = table.get(get);

        System.out.println("查询 user001:");
        System.out.println("  name: " + Bytes.toString(result.getValue(Bytes.toBytes(CF_INFO), Bytes.toBytes("name"))));
        System.out.println("  age: " + Bytes.toString(result.getValue(Bytes.toBytes(CF_INFO), Bytes.toBytes("age"))));
        System.out.println("  score: " + Bytes.toString(result.getValue(Bytes.toBytes(CF_DATA), Bytes.toBytes("score"))));

        table.close();
    }

    private static void scanData(Connection connection) throws IOException {
        Table table = connection.getTable(TableName.valueOf(TABLE_NAME));

        Scan scan = new Scan();
        scan.addFamily(Bytes.toBytes(CF_INFO));
        scan.addFamily(Bytes.toBytes(CF_DATA));

        System.out.println("\n扫描所有数据:");
        try (ResultScanner scanner = table.getScanner(scan)) {
            for (Result result : scanner) {
                System.out.println("Row: " + Bytes.toString(result.getRow()));
                System.out.println("  name: " + Bytes.toString(result.getValue(Bytes.toBytes(CF_INFO), Bytes.toBytes("name"))));
                System.out.println("  age: " + Bytes.toString(result.getValue(Bytes.toBytes(CF_INFO), Bytes.toBytes("age"))));
                System.out.println("  score: " + Bytes.toString(result.getValue(Bytes.toBytes(CF_DATA), Bytes.toBytes("score"))));
            }
        }

        table.close();
    }

    private static void deleteTable(Admin admin) throws IOException {
        TableName tableName = TableName.valueOf(TABLE_NAME);
        if (admin.tableExists(tableName)) {
            admin.disableTable(tableName);
            admin.deleteTable(tableName);
            System.out.println("表 " + TABLE_NAME + " 已删除");
        }
    }
}

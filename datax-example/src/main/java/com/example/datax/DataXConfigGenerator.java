package com.example.datax;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;

import java.io.FileWriter;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * DataX 配置生成器
 * 
 * 用于动态生成DataX配置文件
 * 适用于需要根据参数动态生成配置的场景
 */
public class DataXConfigGenerator {

    /**
     * 生成MySQL到HDFS的配置
     */
    public static void generateMySQLToHDFSConfig(
            String mysqlHost, int mysqlPort, String mysqlDatabase,
            String mysqlUser, String mysqlPassword, String tableName,
            String hdfsPath, String outputFileName) throws IOException {

        Map<String, Object> job = new HashMap<>();
        
        // Setting配置
        Map<String, Object> setting = new HashMap<>();
        Map<String, Object> speed = new HashMap<>();
        speed.put("channel", 3);
        speed.put("byte", 1048576);
        speed.put("record", 10000);
        setting.put("speed", speed);
        
        Map<String, Object> errorLimit = new HashMap<>();
        errorLimit.put("record", 0);
        errorLimit.put("percentage", 0.02);
        setting.put("errorLimit", errorLimit);
        job.put("setting", setting);

        // Content配置
        List<Map<String, Object>> content = new ArrayList<>();
        Map<String, Object> contentItem = new HashMap<>();
        
        // Reader配置
        Map<String, Object> reader = new HashMap<>();
        reader.put("name", "mysqlreader");
        Map<String, Object> readerParam = new HashMap<>();
        readerParam.put("username", mysqlUser);
        readerParam.put("password", mysqlPassword);
        readerParam.put("column", new String[]{"*"});
        readerParam.put("splitPk", "id");
        
        List<Map<String, Object>> connections = new ArrayList<>();
        Map<String, Object> connection = new HashMap<>();
        connection.put("table", new String[]{tableName});
        connection.put("jdbcUrl", new String[]{
            String.format("jdbc:mysql://%s:%d/%s?useSSL=false&serverTimezone=Asia/Shanghai",
                mysqlHost, mysqlPort, mysqlDatabase)
        });
        connections.add(connection);
        readerParam.put("connection", connections);
        reader.put("parameter", readerParam);
        contentItem.put("reader", reader);

        // Writer配置
        Map<String, Object> writer = new HashMap<>();
        writer.put("name", "hdfswriter");
        Map<String, Object> writerParam = new HashMap<>();
        writerParam.put("defaultFS", "hdfs://namenode:9000");
        writerParam.put("fileType", "text");
        writerParam.put("path", hdfsPath);
        writerParam.put("fileName", outputFileName);
        writerParam.put("writeMode", "truncate");
        writerParam.put("fieldDelimiter", "\t");
        writerParam.put("compress", "gzip");
        writer.put("parameter", writerParam);
        contentItem.put("writer", writer);

        content.add(contentItem);
        job.put("content", content);

        // 转换为JSON并保存
        String json = JSON.toJSONString(job, true);
        String outputPath = "target/datax-jobs/generated-" + tableName + "-to-hdfs.json";
        
        try (FileWriter writer = new FileWriter(outputPath)) {
            writer.write(json);
        }

        System.out.println("Generated DataX config: " + outputPath);
        System.out.println(json);
    }

    /**
     * 生成增量同步配置
     */
    public static void generateIncrementalConfig(
            String mysqlHost, int mysqlPort, String mysqlDatabase,
            String mysqlUser, String mysqlPassword, String tableName,
            String hdfsPath, String lastSyncTime) throws IOException {

        Map<String, Object> job = new HashMap<>();
        
        Map<String, Object> setting = new HashMap<>();
        Map<String, Object> speed = new HashMap<>();
        speed.put("channel", 3);
        setting.put("speed", speed);
        job.put("setting", setting);

        List<Map<String, Object>> content = new ArrayList<>();
        Map<String, Object> contentItem = new HashMap<>();
        
        // Reader配置（带增量条件）
        Map<String, Object> reader = new HashMap<>();
        reader.put("name", "mysqlreader");
        Map<String, Object> readerParam = new HashMap<>();
        readerParam.put("username", mysqlUser);
        readerParam.put("password", mysqlPassword);
        readerParam.put("column", new String[]{"*"});
        readerParam.put("where", "updated_at >= '" + lastSyncTime + "'");
        
        List<Map<String, Object>> connections = new ArrayList<>();
        Map<String, Object> connection = new HashMap<>();
        connection.put("table", new String[]{tableName});
        connection.put("jdbcUrl", new String[]{
            String.format("jdbc:mysql://%s:%d/%s?useSSL=false&serverTimezone=Asia/Shanghai",
                mysqlHost, mysqlPort, mysqlDatabase)
        });
        connections.add(connection);
        readerParam.put("connection", connections);
        reader.put("parameter", readerParam);
        contentItem.put("reader", reader);

        // Writer配置
        Map<String, Object> writer = new HashMap<>();
        writer.put("name", "hdfswriter");
        Map<String, Object> writerParam = new HashMap<>();
        writerParam.put("defaultFS", "hdfs://namenode:9000");
        writerParam.put("fileType", "text");
        writerParam.put("path", hdfsPath);
        writerParam.put("fileName", tableName + "_inc_${date}");
        writerParam.put("writeMode", "append");
        writerParam.put("fieldDelimiter", "\t");
        writer.put("parameter", writerParam);
        contentItem.put("writer", writer);

        content.add(contentItem);
        job.put("content", content);

        String json = JSON.toJSONString(job, true);
        String outputPath = "target/datax-jobs/generated-" + tableName + "-incremental.json";
        
        try (FileWriter fileWriter = new FileWriter(outputPath)) {
            fileWriter.write(json);
        }

        System.out.println("Generated incremental DataX config: " + outputPath);
    }

    public static void main(String[] args) throws IOException {
        // 示例：生成MySQL到HDFS的配置
        generateMySQLToHDFSConfig(
            "mysql", 3306, "testdb",
            "root", "123456", "users",
            "/datax/output/users", "users_${date}"
        );

        // 示例：生成增量同步配置
        generateIncrementalConfig(
            "mysql", 3306, "testdb",
            "root", "123456", "users",
            "/datax/output/users_incremental", "2024-01-01 00:00:00"
        );
    }
}

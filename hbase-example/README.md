# HBase 模块

Apache HBase 学习模块，包含表操作、数据读写、Spark/Flink 集成与二级索引示例。

## 功能特性

- **BasicOperations**：HBase 基础操作
  - 表的创建
  - 数据插入（Put）
  - 数据查询（Get）
  - 数据扫描（Scan）

- **HBaseSparkReadWrite**：HBase + Spark 读写
  - 使用 Spark 分区并行写入 HBase（批量 Put）
  - 使用 Spark 分区并行从 HBase 读取并转为 DataFrame
  - 适用：离线批量导入/导出、Spark 批处理结果落 HBase

- **HBaseFlinkDimJoin**：HBase + Flink 维表 join
  - 主流为订单事件流，维表为用户信息（存于 HBase）
  - 使用 Async I/O 异步查 HBase，将用户名、等级等维表属性 join 到主流
  - 适用：实时流补全用户/商品等维表属性，面试常问

- **SecondaryIndexExample**：HBase 二级索引
  - 主表按 orderId 作 rowkey，索引表按 userId 前缀（userId_orderId）支持按用户查订单
  - 写入时双写主表与索引表；查询时先 scan 索引表再 batch get 主表
  - 面试常问：二级索引实现方式、与 Phoenix 区别、协处理器可做服务端自动维护

## 快速开始

### 方式一：本地运行（无需Docker）

1. 编译项目：
```bash
cd hbase-example
mvn clean package
```

2. 运行示例（任选一个 main）：
```bash
# 基础 CRUD
mvn exec:java -Dexec.mainClass=com.example.hbaselearn.BasicOperations

# HBase + Spark 读写（需先有 user_table，可先跑 BasicOperations）
mvn exec:java -Dexec.mainClass=com.example.hbaselearn.HBaseSparkReadWrite

# HBase + Flink 维表 join（会自动创建并填充 user_dim 维表）
mvn exec:java -Dexec.mainClass=com.example.hbaselearn.HBaseFlinkDimJoin

# 二级索引示例（按 userId 查订单）
mvn exec:java -Dexec.mainClass=com.example.hbaselearn.SecondaryIndexExample
```

### 方式二：使用Docker环境

1. 启动HBase集群：
```bash
cd hbase-example
docker-compose up -d
```

2. 等待HBase启动完成（约30秒）：
```bash
docker logs -f hbase-master
```

3. 查看HBase Web UI：
访问 http://localhost:16010

4. 运行Java程序：
```bash
# 需要先打包
mvn clean package

# 运行程序（需要配置HBase连接）
mvn exec:java -Dexec.mainClass=com.example.hbaselearn.BasicOperations \
  -Dexec.args="localhost:2181"
```

5. 使用HBase Shell：
```bash
docker exec -it hbase-master hbase shell
```

6. 停止集群：
```bash
docker-compose down
```

## 配置说明

程序默认连接到 `localhost:2181` 的Zookeeper。如果使用Docker环境，确保：
- Zookeeper运行在2181端口
- HBase Master和RegionServer已启动
- 网络配置正确

## 数据与表说明

- **BasicOperations**：表 `user_table`，列族 `info`、`data`
- **HBaseSparkReadWrite**：读写同一张 `user_table`，可与 BasicOperations 共用
- **HBaseFlinkDimJoin**：维表 `user_dim`，列族 `info`（name、level），程序启动时会自动创建并写入示例数据
- **SecondaryIndexExample**：主表 `orders`（rowkey=orderId）、索引表 `orders_by_user`（rowkey=userId_orderId）

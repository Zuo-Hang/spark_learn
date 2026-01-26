# HBase 模块

Apache HBase 学习模块，包含表操作、数据读写和Scan示例。

## 功能特性

- **BasicOperations**: HBase基础操作示例，包括：
  - 表的创建
  - 数据插入
  - 数据查询（Get）
  - 数据扫描（Scan）

## 快速开始

### 方式一：本地运行（无需Docker）

1. 编译项目：
```bash
cd modules/hbase
mvn clean package
```

2. 运行基础操作示例：
```bash
mvn exec:java -Dexec.mainClass=com.example.hbaselearn.BasicOperations
```

### 方式二：使用Docker环境

1. 启动HBase集群：
```bash
cd modules/hbase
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

## 数据操作

- 创建表：`user_table`，包含列族 `info` 和 `data`
- 插入示例用户数据
- 查询和扫描数据

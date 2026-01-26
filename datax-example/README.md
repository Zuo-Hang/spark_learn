# DataX 模块

DataX 学习模块，包含批处理数据同步示例，演示MySQL、PostgreSQL到HDFS、HBase等数据同步。

## 功能特性

### 支持的Reader（数据源）
- **MySQL Reader**: 从MySQL数据库读取数据
- **PostgreSQL Reader**: 从PostgreSQL数据库读取数据
- 支持全量和增量同步

### 支持的Writer（目标系统）
- **HDFS Writer**: 写入HDFS文件系统
- **HBase Writer**: 写入HBase数据库
- 支持多种文件格式（Text、ORC、Parquet等）

### 示例配置

1. **mysql-to-hdfs.json**: MySQL到HDFS全量同步
2. **mysql-to-hbase.json**: MySQL到HBase同步
3. **mysql-incremental.json**: MySQL增量同步到HDFS
4. **postgres-to-hdfs.json**: PostgreSQL到HDFS同步

## DataX vs Flink CDC

| 特性 | DataX | Flink CDC |
|------|-------|-----------|
| **同步模式** | 批处理（定时执行） | 实时流式同步 |
| **数据捕获** | SQL查询 | Binlog/逻辑复制 |
| **延迟** | 分钟级/小时级 | 秒级/毫秒级 |
| **增量方式** | 基于时间戳字段 | 自动捕获变更 |
| **资源消耗** | 执行时占用 | 持续运行 |
| **适用场景** | 离线ETL、定时同步 | 实时数据同步 |

## 快速开始

### 前置要求

- Java 8+
- Python 2.7+ 或 3.x
- Maven 3.8+
- Docker & Docker Compose

### 安装DataX

DataX需要下载完整包：

```bash
# 下载DataX
wget https://github.com/alibaba/DataX/archive/refs/heads/master.zip
unzip master.zip
cd DataX-master
mvn clean package -DskipTests

# 或者使用预编译版本
# 下载地址：https://github.com/alibaba/DataX/releases
```

### 启动环境

```bash
cd datax-example
docker-compose up -d
```

等待服务启动完成（约60-90秒）。

### 运行示例

#### 方式一：使用DataX命令行（推荐）

```bash
# 进入DataX容器
docker exec -it datax-runner bash

# 下载并安装DataX（如果还没有）
cd /opt/datax
# 下载DataX完整包到这里

# 运行MySQL到HDFS的同步
python /opt/datax/bin/datax.py /opt/datax/job/mysql-to-hdfs.json
```

#### 方式二：使用Java代码

```bash
# 编译项目
mvn clean package

# 生成配置
mvn exec:java -Dexec.mainClass=com.example.datax.DataXConfigGenerator

# 运行作业（需要DataX完整包）
mvn exec:java -Dexec.mainClass=com.example.datax.DataXJobRunner \
  -Dexec.args="mysql-to-hdfs.json"
```

## 配置文件说明

### 基本结构

```json
{
    "job": {
        "setting": {
            "speed": {
                "channel": 3,        // 并发通道数
                "byte": 1048576,      // 字节流控
                "record": 10000       // 记录流控
            },
            "errorLimit": {
                "record": 0,         // 错误记录数限制
                "percentage": 0.02   // 错误百分比限制
            }
        },
        "content": [
            {
                "reader": { ... },   // Reader配置
                "writer": { ... }     // Writer配置
            }
        ]
    }
}
```

### MySQL Reader配置

```json
{
    "name": "mysqlreader",
    "parameter": {
        "username": "root",
        "password": "123456",
        "column": ["*"],  // 或指定列 ["id", "name", "email"]
        "splitPk": "id",  // 分片字段（用于并行读取）
        "connection": [
            {
                "table": ["users"],
                "jdbcUrl": [
                    "jdbc:mysql://mysql:3306/testdb?useSSL=false"
                ]
            }
        ]
    }
}
```

### HDFS Writer配置

```json
{
    "name": "hdfswriter",
    "parameter": {
        "defaultFS": "hdfs://namenode:9000",
        "fileType": "text",          // text, orc, parquet
        "path": "/datax/output/users",
        "fileName": "users_${date}",
        "writeMode": "truncate",    // truncate, append, nonConflict
        "fieldDelimiter": "\t",
        "compress": "gzip"          // gzip, bzip2, lzo等
    }
}
```

### 增量同步配置

```json
{
    "reader": {
        "parameter": {
            "where": "updated_at >= '2024-01-01 00:00:00'"
        }
    },
    "writer": {
        "parameter": {
            "writeMode": "append"
        }
    }
}
```

## 生产环境最佳实践

### 1. 性能优化

**通道数配置**：
```json
"speed": {
    "channel": 3  // 根据数据量和资源调整，建议2-8
}
```

**分片策略**：
- 大表使用`splitPk`进行并行读取
- 选择高基数字段作为分片键
- 避免选择NULL值较多的字段

### 2. 增量同步策略

**基于时间戳**：
```sql
"where": "updated_at >= '${lastSyncTime}'"
```

**基于自增ID**：
```sql
"where": "id > ${lastMaxId}"
```

**保存同步状态**：
- 使用外部存储（Redis、数据库）保存最后同步时间/ID
- 每次同步后更新状态

### 3. 错误处理

```json
"errorLimit": {
    "record": 0,           // 允许的错误记录数
    "percentage": 0.02     // 允许的错误百分比（2%）
}
```

**建议**：
- 生产环境设置合理的错误阈值
- 监控错误日志，及时处理异常数据
- 对于关键数据，设置`record: 0`确保零错误

### 4. 数据一致性

**全量同步**：
- 使用`writeMode: "truncate"`先清空目标表
- 适合数据量不大或需要完全一致的场景

**增量同步**：
- 使用`writeMode: "append"`追加数据
- 需要目标系统支持去重或幂等写入

### 5. 监控和告警

**关键指标**：
- 同步记录数
- 同步耗时
- 错误记录数
- 数据量大小

**告警规则**：
- 同步失败
- 错误率超过阈值
- 同步时间超过预期

### 6. 调度配置

**使用调度系统**：
- Airflow
- DolphinScheduler
- Crontab（简单场景）

**调度策略**：
- 全量同步：每天凌晨执行
- 增量同步：每小时或每15分钟执行
- 根据业务需求调整频率

### 7. 资源管理

**内存配置**：
```bash
export DATAX_JAVA_OPTS="-Xms1g -Xmx2g"
```

**并发控制**：
- 根据数据库连接数限制调整channel数
- 避免对源数据库造成过大压力

### 8. 数据校验

**同步后校验**：
- 对比源表和目标表记录数
- 抽样对比数据内容
- 检查数据完整性

## 常见问题

### 1. 连接失败

**问题**：无法连接到数据库
**解决**：
- 检查网络连接
- 验证用户名密码
- 检查防火墙规则
- 确认数据库服务运行正常

### 2. 性能慢

**问题**：同步速度慢
**解决**：
- 增加channel数（注意资源限制）
- 使用splitPk进行并行读取
- 优化SQL查询条件
- 检查网络带宽

### 3. 内存溢出

**问题**：OutOfMemoryError
**解决**：
- 增加JVM内存：`-Xmx4g`
- 减少channel数
- 分批处理大数据量

### 4. 数据不一致

**问题**：源表和目标表数据不一致
**解决**：
- 检查增量同步条件
- 验证时间戳字段
- 检查数据去重逻辑
- 对比全量数据

## 与Flink CDC的对比选择

### 选择DataX的场景

- ✅ 定时批量同步（每天/每小时）
- ✅ 离线数据仓库ETL
- ✅ 全量数据迁移
- ✅ 不需要实时性的场景
- ✅ 资源受限，不能持续运行流式作业

### 选择Flink CDC的场景

- ✅ 实时数据同步（秒级延迟）
- ✅ 实时数据湖同步
- ✅ 流式数据处理
- ✅ 需要实时性的业务场景

## 下一步建议

- 集成到调度系统（Airflow、DolphinScheduler）
- 实现自动化的增量同步
- 添加数据质量检查
- 性能调优和压力测试
- 添加更多数据源支持（Oracle、MongoDB等）

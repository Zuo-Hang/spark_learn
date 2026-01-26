-- PostgreSQL初始化脚本
-- 创建测试数据库和表

-- 创建customers表
CREATE TABLE IF NOT EXISTS customers (
    customer_id SERIAL PRIMARY KEY,
    customer_name VARCHAR(100) NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    phone VARCHAR(20),
    address TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 创建索引
CREATE INDEX IF NOT EXISTS idx_customers_email ON customers(email);

-- 插入测试数据
INSERT INTO customers (customer_id, customer_name, email, phone, address) VALUES
(1, 'Alice Smith', 'alice.smith@example.com', '123-456-7890', '123 Main St'),
(2, 'Bob Johnson', 'bob.johnson@example.com', '234-567-8901', '456 Oak Ave'),
(3, 'Carol Williams', 'carol.williams@example.com', '345-678-9012', '789 Pine Rd')
ON CONFLICT (customer_id) DO UPDATE SET customer_name = EXCLUDED.customer_name;

-- 启用逻辑复制（需要在postgresql.conf中配置）
-- 1. 修改postgresql.conf:
--    wal_level = logical
--    max_replication_slots = 4
--    max_wal_senders = 4
--
-- 2. 创建逻辑复制槽（在PostgreSQL中执行）:
--    SELECT * FROM pg_create_logical_replication_slot('flink_slot', 'pgoutput');
--
-- 3. 创建发布（在PostgreSQL中执行）:
--    CREATE PUBLICATION flink_publication FOR TABLE customers;

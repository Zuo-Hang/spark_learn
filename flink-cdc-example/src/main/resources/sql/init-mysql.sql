-- MySQL初始化脚本
-- 创建测试数据库和表

USE testdb;

-- 用户表
CREATE TABLE IF NOT EXISTS users (
    id INT PRIMARY KEY AUTO_INCREMENT,
    name VARCHAR(100) NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    age INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 订单表
CREATE TABLE IF NOT EXISTS orders (
    order_id BIGINT PRIMARY KEY AUTO_INCREMENT,
    user_id INT NOT NULL,
    product_id INT,
    amount DECIMAL(10,2) NOT NULL,
    status VARCHAR(50) DEFAULT 'pending',
    order_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (user_id) REFERENCES users(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 产品表
CREATE TABLE IF NOT EXISTS products (
    product_id INT PRIMARY KEY AUTO_INCREMENT,
    product_name VARCHAR(200) NOT NULL,
    category VARCHAR(100),
    price DECIMAL(10,2) NOT NULL,
    stock INT DEFAULT 0,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 插入测试数据
INSERT INTO users (id, name, email, age) VALUES
(1, 'Alice', 'alice@example.com', 28),
(2, 'Bob', 'bob@example.com', 34),
(3, 'Carol', 'carol@example.com', 26)
ON DUPLICATE KEY UPDATE name=VALUES(name);

INSERT INTO orders (order_id, user_id, product_id, amount, status) VALUES
(1001, 1, 101, 120.50, 'completed'),
(1002, 2, 102, 85.00, 'pending'),
(1003, 1, 103, 200.00, 'completed')
ON DUPLICATE KEY UPDATE amount=VALUES(amount);

INSERT INTO products (product_id, product_name, category, price, stock) VALUES
(101, 'Laptop', 'Electronics', 999.99, 10),
(102, 'Mouse', 'Electronics', 29.99, 50),
(103, 'Keyboard', 'Electronics', 79.99, 30)
ON DUPLICATE KEY UPDATE product_name=VALUES(product_name);

-- 启用binlog（Debezium镜像已默认启用）
-- 确保MySQL配置包含：
-- log-bin=mysql-bin
-- binlog-format=row
-- binlog-row-image=full

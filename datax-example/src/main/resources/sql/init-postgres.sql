-- PostgreSQL初始化脚本（与flink-cdc-example共享）
CREATE TABLE IF NOT EXISTS customers (
    customer_id SERIAL PRIMARY KEY,
    customer_name VARCHAR(100) NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    phone VARCHAR(20),
    address TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_customers_email ON customers(email);

INSERT INTO customers (customer_id, customer_name, email, phone, address) VALUES
(1, 'Alice Smith', 'alice.smith@example.com', '123-456-7890', '123 Main St'),
(2, 'Bob Johnson', 'bob.johnson@example.com', '234-567-8901', '456 Oak Ave'),
(3, 'Carol Williams', 'carol.williams@example.com', '345-678-9012', '789 Pine Rd')
ON CONFLICT (customer_id) DO UPDATE SET customer_name = EXCLUDED.customer_name;

-- init_database.sql
-- Sets up the source-of-truth "customers" table (simulating an upstream OLTP system)
-- plus a "raw" schema where our extractors land data before dbt transforms it.
--
-- Run as: psql -U postgres -f sql/init_database.sql

CREATE DATABASE analytics;
\c analytics;

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics; -- dbt marts land here

-- ---------------------------------------------------------------------------
-- Upstream source table: simulates the production Postgres customers table
-- our DatabaseExtractor pulls from.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS customers (
    customer_id INTEGER PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    registration_date DATE NOT NULL,
    status VARCHAR(20) DEFAULT 'active',
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO customers (customer_id, name, email, registration_date, status, last_updated) VALUES
(1001, 'Alice Johnson', 'alice.johnson@email.com', '2023-01-15', 'active',   '2024-02-01 10:00:00'),
(1002, 'Bob Smith',     'bob.smith@email.com',     '2023-02-20', 'active',   '2024-02-01 10:00:00'),
(1003, 'Carol Davis',   'carol.davis@email.com',   '2023-03-10', 'inactive', '2024-01-28 15:30:00'),
(1004, 'David Wilson',  'david.wilson@email.com',  '2023-04-05', 'active',   '2024-02-01 10:00:00'),
(1005, 'Eve Brown',     'eve.brown@email.com',     '2023-05-12', 'active',   '2024-01-30 09:15:00')
ON CONFLICT (customer_id) DO NOTHING;

-- ---------------------------------------------------------------------------
-- Raw landing tables: extractors write here, unmodified except for typing.
-- dbt staging models read FROM these. This is the ELT pattern -- extractors
-- never transform, they only land data.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id INTEGER,
    name VARCHAR(100),
    email VARCHAR(100),
    registration_date DATE,
    status VARCHAR(20),
    last_updated TIMESTAMP,
    _extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _source VARCHAR(50) DEFAULT 'postgres_customers'
);

CREATE TABLE IF NOT EXISTS raw.orders (
    order_id VARCHAR(50),
    customer_id INTEGER,
    order_date DATE,
    total_amount NUMERIC(10,2),
    _extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _source VARCHAR(50) DEFAULT 'orders_api'
);

CREATE TABLE IF NOT EXISTS raw.order_items (
    order_id VARCHAR(50),
    product_id VARCHAR(50),
    quantity INTEGER,
    unit_price NUMERIC(10,2),
    _extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.products (
    product_id VARCHAR(50),
    name VARCHAR(200),
    category VARCHAR(100),
    price NUMERIC(10,2),
    supplier VARCHAR(200),
    _extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _source VARCHAR(50) DEFAULT 'product_catalog_csv'
);

-- Pipeline run log -- used by the Airflow DAG's data-quality gate and by
-- the "resume from failure" logic described in the requirements.
CREATE TABLE IF NOT EXISTS raw.pipeline_runs (
    run_id SERIAL PRIMARY KEY,
    dag_run_id VARCHAR(200),
    stage VARCHAR(50),          -- extract_customers / extract_orders / extract_products / dbt / spark
    status VARCHAR(20),         -- success / failed
    rows_processed INTEGER,
    started_at TIMESTAMP,
    finished_at TIMESTAMP,
    error_message TEXT
);

-- ---------------------------------------------------------------------------
-- Pipeline user + permissions
-- ---------------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'pipeline_user') THEN
        CREATE USER pipeline_user WITH PASSWORD 'secure_password';
    END IF;
END
$$;

GRANT ALL PRIVILEGES ON DATABASE analytics TO pipeline_user;
GRANT ALL PRIVILEGES ON SCHEMA raw, analytics, public TO pipeline_user;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA raw, analytics, public TO pipeline_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA raw, analytics, public TO pipeline_user;

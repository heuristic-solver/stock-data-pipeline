-- Create Airflow database and user
CREATE USER airflow WITH PASSWORD 'airflow';
CREATE DATABASE airflow_db OWNER airflow;
GRANT ALL PRIVILEGES ON DATABASE airflow_db TO airflow;

-- Create Stock database and user
CREATE USER stock_user WITH PASSWORD 'stock_pass';
CREATE DATABASE stock_data OWNER stock_user;
GRANT ALL PRIVILEGES ON DATABASE stock_data TO stock_user;

-- Connect to stock_data database and create tables
\c stock_data;

-- Grant CONNECT privilege (important!)
GRANT CONNECT ON DATABASE stock_data TO stock_user;

-- Create tables as postgres (owner)
CREATE TABLE IF NOT EXISTS stock_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    open_price DECIMAL(15, 4),
    high_price DECIMAL(15, 4),
    low_price DECIMAL(15, 4),
    close_price DECIMAL(15, 4),
    volume BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(symbol, timestamp)
);

-- Grant ALL privileges on tables to stock_user
GRANT ALL PRIVILEGES ON TABLE stock_prices TO stock_user;
GRANT USAGE, SELECT ON SEQUENCE stock_prices_id_seq TO stock_user;

CREATE INDEX IF NOT EXISTS idx_stock_prices_symbol ON stock_prices(symbol);
CREATE INDEX IF NOT EXISTS idx_stock_prices_timestamp ON stock_prices(timestamp);

-- Create simple metadata table
CREATE TABLE IF NOT EXISTS stock_metadata (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL UNIQUE,
    company_name VARCHAR(255),
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Grant privileges on metadata table too
GRANT ALL PRIVILEGES ON TABLE stock_metadata TO stock_user;
GRANT USAGE, SELECT ON SEQUENCE stock_metadata_id_seq TO stock_user;

-- Also grant privileges on schema
GRANT USAGE ON SCHEMA public TO stock_user;
GRANT CREATE ON SCHEMA public TO stock_user;
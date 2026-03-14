CREATE TABLE dim_client (
    client_key SERIAL PRIMARY KEY,
    client_ip VARCHAR(50) NOT NULL,
    country VARCHAR(100),
    city VARCHAR(100),
    region VARCHAR(100),
    is_crawler BOOLEAN DEFAULT FALSE,
    crawler_name VARCHAR(100),
    CONSTRAINT uq_dim_client UNIQUE (client_ip)
);
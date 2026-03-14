CREATE TABLE dim_os (
    os_key SERIAL PRIMARY KEY,
    os_name VARCHAR(100) NOT NULL,
    os_version VARCHAR(50),
    CONSTRAINT uq_dim_os
        UNIQUE (os_name, os_version)
);
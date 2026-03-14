CREATE TABLE dim_status (
    status_key SERIAL PRIMARY KEY,
    http_status INT NOT NULL,
    sub_status INT,
    win32_status INT,
    is_error BOOLEAN NOT NULL,
    CONSTRAINT uq_dim_status
        UNIQUE (http_status, sub_status, win32_status)
);
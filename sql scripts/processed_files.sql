CREATE TABLE processed_files (
    file_name TEXT,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT processed_files_pkey PRIMARY KEY (file_name)
);
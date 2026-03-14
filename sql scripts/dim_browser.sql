CREATE TABLE dim_browser (
    browser_key SERIAL PRIMARY KEY,
    browser_name VARCHAR(100) NOT NULL,
    browser_version VARCHAR(50),
    CONSTRAINT uq_dim_browser
        UNIQUE (browser_name, browser_version)
);
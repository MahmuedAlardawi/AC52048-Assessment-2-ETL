CREATE TABLE fact_requests (
    fact_request_id SERIAL PRIMARY KEY,
    date_key INT REFERENCES dim_date(date_key),
    time_key INT REFERENCES dim_time(time_key),
    client_key INT REFERENCES dim_client(client_key),
    resource_key INT REFERENCES dim_resource(resource_key),
    status_key INT REFERENCES dim_status(status_key),
    browser_key INT REFERENCES dim_browser(browser_key),
    os_key INT REFERENCES dim_os(os_key),
    referrer_key INT REFERENCES dim_referrer(referrer_key),
    request_count INT DEFAULT 1,
    time_taken_ms INT,
);
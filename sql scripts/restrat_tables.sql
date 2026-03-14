TRUNCATE TABLE 
    fact_requests,
    dim_time,
    dim_date,
    dim_resource,
    dim_browser,
    dim_client,
    dim_status,
    dim_os,
    dim_referrer,
    processed_files
RESTART IDENTITY CASCADE;
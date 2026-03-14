CREATE TABLE dim_referrer (
    referrer_key SERIAL PRIMARY KEY,
    referrer_url TEXT,
    referrer_domain VARCHAR(255),
    CONSTRAINT uq_dim_referrer UNIQUE (referrer_url)
);
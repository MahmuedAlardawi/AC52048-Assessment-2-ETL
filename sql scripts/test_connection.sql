CREATE TABLE test_connection (
    id SERIAL PRIMARY KEY,
    message TEXT
);

INSERT INTO test_connection (message)
VALUES ('Warehouse is working');

SELECT * FROM test_connection;
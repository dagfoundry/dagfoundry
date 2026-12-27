CREATE TABLE customers_staging AS
SELECT customer_id, name, country
FROM customers
WHERE updated_at >= '{{ ds }}'

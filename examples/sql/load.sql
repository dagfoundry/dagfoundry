INSERT INTO fact_orders (order_id, customer_id, amount)
SELECT order_id, customer_id, amount
FROM orders_staging

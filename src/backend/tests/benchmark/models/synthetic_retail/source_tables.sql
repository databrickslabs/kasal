-- Source tables of the benchmark model synthetic_retail. Every row is generated
-- here: there is no source data set. Needed for a live run only (deploy, check,
-- reconciliation); the offline run reads no table. Not executed as part of any
-- test: see "Verification status" in src/docs/powerbi/benchmark.md.

CREATE SCHEMA IF NOT EXISTS main.kasal_benchmark_synthetic_retail;

CREATE OR REPLACE TABLE main.kasal_benchmark_synthetic_retail.calendar AS
SELECT date, year(date) AS year, month(date) AS month, trunc(date, 'MM') AS year_month
FROM (SELECT explode(sequence(DATE'2024-01-01', DATE'2025-12-31', INTERVAL 1 DAY)) AS date);

CREATE OR REPLACE TABLE main.kasal_benchmark_synthetic_retail.product AS
SELECT id AS product_id,
       concat('Product ', id) AS product_name,
       element_at(array('Bikes', 'Accessories', 'Clothing'), 1 + CAST(id % 3 AS INT)) AS category,
       concat('Subcategory ', id % 6) AS subcategory
FROM range(1, 41);

CREATE OR REPLACE TABLE main.kasal_benchmark_synthetic_retail.store AS
SELECT id AS store_id,
       concat('Store ', id) AS store_name,
       element_at(array('Austria', 'Germany', 'France', 'Italy'), 1 + CAST(id % 4 AS INT)) AS country,
       element_at(array('North', 'South'), 1 + CAST(id % 2 AS INT)) AS region
FROM range(1, 13);

CREATE OR REPLACE TABLE main.kasal_benchmark_synthetic_retail.sales AS
SELECT date_add(DATE'2024-01-01', CAST(id % 731 AS INT)) AS order_date,
       1 + id % 40 AS product_id,
       1 + id % 12 AS store_id,
       1 + id % 500 AS customer_id,
       element_at(array('Online', 'Store', 'Outlet'), 1 + CAST(id % 3 AS INT)) AS channel,
       CAST(10 + id % 90 AS DECIMAL(10, 2)) AS unit_price,
       CAST((id % 4) * 0.05 AS DECIMAL(4, 2)) AS discount_rate,
       1 + id % 12 AS quantity,
       CAST((1 + id % 12) * (10 + id % 90) AS DECIMAL(12, 2)) AS sales_amount,
       CAST((1 + id % 12) * (10 + id % 90) * 0.6 AS DECIMAL(12, 2)) AS cost_amount
FROM range(0, 20000);

CREATE OR REPLACE TABLE main.kasal_benchmark_synthetic_retail.returns AS
SELECT date_add(DATE'2024-01-08', CAST(id % 724 AS INT)) AS return_date,
       1 + id % 40 AS product_id,
       1 + id % 12 AS store_id,
       element_at(array('Online', 'Store'), 1 + CAST(id % 2 AS INT)) AS return_channel,
       1 + id % 3 AS return_quantity,
       CAST((1 + id % 3) * (10 + id % 90) AS DECIMAL(12, 2)) AS refund_amount
FROM range(0, 1500);

CREATE OR REPLACE TABLE main.kasal_benchmark_synthetic_retail.orders AS
SELECT order_date, sum(sales_amount) AS net_value
FROM main.kasal_benchmark_synthetic_retail.sales
GROUP BY order_date;

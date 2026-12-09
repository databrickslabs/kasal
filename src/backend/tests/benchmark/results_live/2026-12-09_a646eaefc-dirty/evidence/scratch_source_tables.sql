-- The source tables of this run: a sample of samples.tpch (every 2500th customer
-- and all of their orders), in a scratch schema, with the names publish-powerbi
-- reads (src_ + the Power BI table name). The Power BI model was published from
-- exactly these rows (inline partitions), so both sides hold the same data:
-- 300 customers, 2,960 orders, 2,557 calendar days, 35 targets.
--
-- Two differences from source_tables.sql, on purpose:
--   - the sums are DOUBLE, the type the Power BI model holds them in;
--   - the calendar covers whole years (1992-01-01 to 1998-12-31), as Power BI
--     time intelligence expects of a date table. The last order is on
--     1998-08-01, so the calendar has four months with no order (1998-09 to 12).

CREATE SCHEMA IF NOT EXISTS main.kasal_bench_pbi;

CREATE OR REPLACE TABLE main.kasal_bench_pbi.src_dim_customer AS
SELECT c.c_custkey AS customer_key, c.c_name AS customer_name, initcap(c.c_mktsegment) AS market_segment,
       initcap(n.n_name) AS nation, initcap(r.r_name) AS region
FROM samples.tpch.customer c
JOIN samples.tpch.nation n ON n.n_nationkey = c.c_nationkey
JOIN samples.tpch.region r ON r.r_regionkey = n.n_regionkey
WHERE c.c_custkey % 2500 = 1;

CREATE OR REPLACE TABLE main.kasal_bench_pbi.src_fact_sales AS
SELECT o.o_orderkey AS order_key, o.o_custkey AS customer_key, o.o_orderdate AS order_date,
       CASE o.o_orderstatus WHEN 'F' THEN 'Fulfilled' WHEN 'O' THEN 'Open' ELSE 'Partial' END AS order_status,
       d.region AS region,
       CAST(sum(l.l_quantity) AS DOUBLE) AS quantity,
       CAST(sum(l.l_extendedprice) AS DOUBLE) AS gross_revenue,
       CAST(sum(l.l_extendedprice * (1 - l.l_discount)) AS DOUBLE) AS net_revenue
FROM samples.tpch.orders o
JOIN samples.tpch.lineitem l ON l.l_orderkey = o.o_orderkey
JOIN main.kasal_bench_pbi.src_dim_customer d ON d.customer_key = o.o_custkey
GROUP BY ALL;

CREATE OR REPLACE TABLE main.kasal_bench_pbi.src_dim_calendar AS
WITH bounds AS (SELECT min(order_date) AS first_date, max(order_date) AS last_date FROM main.kasal_bench_pbi.src_fact_sales)
SELECT date, year(date) AS year, month(date) AS month, trunc(date, 'MM') AS year_month, date_format(date, 'yyyy-MM') AS period_label
FROM (SELECT explode(sequence(trunc(first_date, 'YEAR'), last_day(add_months(trunc(last_date, 'YEAR'), 11)), INTERVAL 1 DAY)) AS date FROM bounds);

CREATE OR REPLACE TABLE main.kasal_bench_pbi.src_sales_targets AS
SELECT region, year(order_date) AS year, round(sum(net_revenue) * 1.05, 2) AS target_revenue
FROM main.kasal_bench_pbi.src_fact_sales GROUP BY region, year(order_date);

-- Source tables of the benchmark model example_sales, built from the Databricks
-- sample data `samples.tpch`. One table per Power BI table of the model.
-- Needed for a live run only (deploy, check, reconciliation); the offline run
-- reads no table. Not executed as part of any test: see "Verification status"
-- in src/docs/powerbi/benchmark.md.

CREATE SCHEMA IF NOT EXISTS main.kasal_benchmark_example_sales;

-- Dim_Calendar: one row per date between the first and the last order.
CREATE OR REPLACE TABLE main.kasal_benchmark_example_sales.dim_calendar AS
WITH bounds AS (
  SELECT min(o_orderdate) AS first_date, max(o_orderdate) AS last_date
  FROM samples.tpch.orders
)
SELECT date,
       year(date) AS year,
       month(date) AS month,
       trunc(date, 'MM') AS year_month,
       date_format(date, 'yyyy-MM') AS period_label
FROM (SELECT explode(sequence(first_date, last_date, INTERVAL 1 DAY)) AS date FROM bounds);

-- Dim_Customer: one row per customer, with nation and region.
CREATE OR REPLACE TABLE main.kasal_benchmark_example_sales.dim_customer AS
SELECT c.c_custkey AS customer_key,
       c.c_name AS customer_name,
       initcap(c.c_mktsegment) AS market_segment,
       initcap(n.n_name) AS nation,
       initcap(r.r_name) AS region
FROM samples.tpch.customer c
JOIN samples.tpch.nation n ON n.n_nationkey = c.c_nationkey
JOIN samples.tpch.region r ON r.r_regionkey = n.n_regionkey;

-- Fact_Sales: one row per order.
CREATE OR REPLACE TABLE main.kasal_benchmark_example_sales.fact_sales AS
SELECT o.o_orderkey AS order_key,
       o.o_custkey AS customer_key,
       o.o_orderdate AS order_date,
       CASE o.o_orderstatus WHEN 'F' THEN 'Fulfilled' WHEN 'O' THEN 'Open' ELSE 'Partial' END AS order_status,
       initcap(r.r_name) AS region,
       sum(l.l_quantity) AS quantity,
       sum(l.l_extendedprice) AS gross_revenue,
       sum(l.l_extendedprice * (1 - l.l_discount)) AS net_revenue
FROM samples.tpch.orders o
JOIN samples.tpch.lineitem l ON l.l_orderkey = o.o_orderkey
JOIN samples.tpch.customer c ON c.c_custkey = o.o_custkey
JOIN samples.tpch.nation n ON n.n_nationkey = c.c_nationkey
JOIN samples.tpch.region r ON r.r_regionkey = n.n_regionkey
GROUP BY ALL;

-- Sales_Targets: one row per region and year. Invented: 5 % above the net revenue.
CREATE OR REPLACE TABLE main.kasal_benchmark_example_sales.sales_targets AS
SELECT region, year(order_date) AS year, round(sum(net_revenue) * 1.05, 2) AS target_revenue
FROM main.kasal_benchmark_example_sales.fact_sales
GROUP BY region, year(order_date);

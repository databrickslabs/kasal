-- Source tables of the benchmark model sales_returns_sample, with SYNTHETIC rows.
--
-- The sample's own data is not redistributed, so these tables hold rows generated
-- here, by arithmetic on row numbers (no random seed, no hash): running this file
-- twice gives the same rows. Nothing is copied from the sample's data, and no
-- customer data is used.
--
-- Needed for a live run only (deploy, check, reference comparison). The offline run
-- reads no table. Not executed as part of any test: see "Verification status" in
-- src/docs/powerbi/benchmark.md.
--
-- The committed mquery.json reads the tables without the src_ prefix. The tables
-- here carry the prefix, because the generator names each view after its Power BI
-- table (sales, product, store, calendar, association) and a view cannot replace a
-- table of the same name in one schema. For a run, copy mquery.json and change each
-- FROM to the prefixed table in the scratch schema (see README.md, "Source tables").
--
-- The data (about 3,500 sales rows over 2017-01-01 to 2019-12-31, 1,065 days with rows):
--   * products 11 and 12 are twins: the same price, and the same rows as product 1
--     with their own ids, so they tie in every measure (ties in the ranks);
--   * product 13 and store 9 have no sales rows (dimension members with no facts);
--   * 20 % of the rows are returns (Status 'Returned');
--   * June 2018 has no sales (a month gap, so its measures are empty on both sides).

CREATE SCHEMA IF NOT EXISTS main.kasal_benchmark_sales_returns;

-- src_product: 13 products, 4 segments, 3 categories.
CREATE OR REPLACE TABLE main.kasal_benchmark_sales_returns.src_product AS
SELECT CAST(id AS INT) AS ProductID,
       CONCAT('Product ', LPAD(CAST(id AS STRING), 2, '0')) AS Product,
       CAST(pmod(id, 3) + 1 AS INT) AS CategoryID,
       CONCAT('Category ', CHR(64 + pmod(id, 3) + 1)) AS Category,
       CAST(pmod(id, 4) + 1 AS INT) AS SegmentID,
       CONCAT('Segment ', CAST(pmod(id, 4) + 1 AS STRING)) AS Segment,
       CAST(CASE WHEN id IN (11, 12) THEN 35.00 ELSE 10.00 + 2.50 * id END AS DECIMAL(10, 2)) AS Price
FROM (SELECT explode(sequence(1, 13)) AS id);

-- src_store: 9 stores; store 9 has no sales.
CREATE OR REPLACE TABLE main.kasal_benchmark_sales_returns.src_store AS
SELECT CAST(id AS INT) AS StoreID,
       CONCAT('Store ', LPAD(CAST(id AS STRING), 2, '0')) AS Store,
       CASE pmod(id, 3) WHEN 0 THEN 'Hyper' WHEN 1 THEN 'Super' ELSE 'Small' END AS Type,
       CAST(-120.0 + 0.5 * id AS DOUBLE) AS Longitude,
       CAST(35.0 + 0.25 * id AS DOUBLE) AS Latitude
FROM (SELECT explode(sequence(1, 9)) AS id);

-- src_calendar: one row per day, 2017-01-01 to 2019-12-31.
CREATE OR REPLACE TABLE main.kasal_benchmark_sales_returns.src_calendar AS
SELECT d AS Date,
       date_format(d, 'MMMM') AS Month,
       CAST(year(d) * 100 + month(d) AS INT) AS MonthSort,
       CAST(weekofyear(d) AS INT) AS Week
FROM (SELECT explode(sequence(DATE'2017-01-01', DATE'2019-12-31', INTERVAL 1 DAY)) AS d);

-- src_sales: the fact, one row per sale or return. Base rows first, then the twins
-- of product 1 for products 11 and 12.
CREATE OR REPLACE TABLE main.kasal_benchmark_sales_returns.src_sales AS
WITH base AS (
  SELECT n AS ID,
         date_add(DATE'2017-01-01', CAST(pmod(n * 37, 1095) AS INT)) AS Date,
         CAST(pmod(n * 13, 10) + 1 AS INT) AS ProductID,
         CAST(pmod(n * 7, 8) + 1 AS INT) AS StoreID,
         -- n DIV 10 is independent of the product (the product is n mod 10), so each
         -- product has returns; a status on n mod 5 would tie returns to products 1 and 6.
         CASE WHEN pmod(CAST(n DIV 10 AS BIGINT), 5) = 0 THEN 'Returned' ELSE 'Sold' END AS Status,
         CAST(pmod(n * 17, 9) + 1 AS INT) AS Unit,
         CAST(pmod(n, 3) AS INT) AS Discount
  FROM (SELECT explode(sequence(1, 3000)) AS n)
),
priced AS (
  SELECT ID, Date, ProductID, StoreID, Status, Unit,
         CAST(ROUND(Unit * (10.0 + 2.5 * ProductID) * (1 - 0.05 * Discount), 2) AS DECIMAL(12, 2)) AS Amount
  FROM base
),
twins AS (
  SELECT ID + 100000 AS ID, Date, 11 AS ProductID, StoreID, Status, Unit, Amount
  FROM priced WHERE ProductID = 1
  UNION ALL
  SELECT ID + 200000 AS ID, Date, 12 AS ProductID, StoreID, Status, Unit, Amount
  FROM priced WHERE ProductID = 1
)
SELECT ID, Date, ProductID, StoreID, Status, Unit, Amount
FROM (
  SELECT ID, Date, ProductID, StoreID, Status, Unit, Amount FROM priced
  UNION ALL
  SELECT ID, Date, ProductID, StoreID, Status, Unit, Amount FROM twins
) rows_all
-- A month gap: June 2018 has no rows, so the measures of that month are empty,
-- and the previous-month measures of July 2018 read an empty month.
WHERE NOT (Date >= DATE'2018-06-01' AND Date < DATE'2018-07-01');

-- src_association: 40 rules between products 1 to 10.
CREATE OR REPLACE TABLE main.kasal_benchmark_sales_returns.src_association AS
SELECT CAST(n AS INT) AS RuleID,
       CAST(pmod(n, 10) + 1 AS INT) AS LeftItemSetId,
       CAST(pmod(n * 3, 10) + 1 AS INT) AS RightItemSetId,
       CAST(pmod(n * 7, 100) / 100.0 AS DOUBLE) AS Probability,
       CAST(pmod(n * 11, 50) / 10.0 AS DOUBLE) AS Importance,
       CAST(pmod(n * 13, 200) + 1 AS INT) AS Support
FROM (SELECT explode(sequence(1, 40)) AS n);

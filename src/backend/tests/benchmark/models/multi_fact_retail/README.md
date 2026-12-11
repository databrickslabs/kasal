# Benchmark model: multi_fact_retail

A made-up retail model with four facts that share some dimensions but not all, for the
combined view option `multi_fact_views: conformed` (see `src/docs/powerbi/tool-86-uc-metric-view-generator.md`).

- **Orders** (store, product, calendar), **Shipments** (store, calendar), **Returns** (store,
  product, calendar), **Stock** (product and region, a snapshot with no date).
- **Store** relates many to one to **Region**, so a fact that joins Store reaches Region through
  it (a snowflake chain). Stock joins Region directly.
- Orders, Shipments and Returns share the calendar and the store; Orders, Returns and Stock
  share the product; Stock and Shipments share no join of their own, only the region: Shipments
  reaches it through the store.

What the model exercises, offline:

- `Stock Cover` and `Net Units` read two facts that share a dimension: a combined view on
  the product (Stock and Orders) and one on the store (Orders, Shipments, Returns) are built.
- `Stock Gap` reads a column of Orders in a different case from its SQL column. That is the
  combined-view defect that emptied a view: the combined view must write it.
- `Shipped Against Stock` reads Shipments and Stock. They share no direct join; Shipments
  reaches Region through Store (a chain of many-to-one links), Stock joins Region, so the two
  are conformed on Region. Its part of the view reads the region key through the store join.
- The conformed join keys (`store_id`, `product_id`) are exposed as dimensions of the
  combined views under the fact-side names.

The facts' tables are made up; no data is in this folder (offline run only).

## Origin and license

- **Origin.** Written for this benchmark. Every name and every value is made up; nothing comes
  from a customer model or a published sample.
- **License.** No third-party content. The folder is under the repository's licence.

## Expected inventory

`inventory.json` lists the 13 measures by class:

| Class | Count |
|---|---|
| `aggregate` | 6 |
| `arithmetic` | 5 |
| `cross_fact` | 2 |

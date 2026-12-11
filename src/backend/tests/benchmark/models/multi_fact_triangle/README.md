# Benchmark model: multi_fact_triangle

A made-up retail model with three facts in a triangle, for the approximation of a measure over
several facts that no combined view holds (`approximations: label`, see
`src/docs/powerbi/tool-86-uc-metric-view-generator.md`, "A measure over several facts that no
combined view holds").

- **Orders** (store, product), **Shipments** (store, calendar), **Stock** (product, calendar).
- Every two facts share one dimension and no dimension is shared by all three, so the combined view
  refuses a measure over all three ("share no conformed dimension").
- Dimensions: **Store**, **Product**, **Calendar**. None of them is a fact (no aggregate column).

What the model exercises, offline:

- `Orders Less Shipped` reads Orders and Shipments: they share the store. The combined view does not
  translate its plain `SUM - SUM`, so the rule places it on Orders with the shipments part joined on
  `store_id`.
- `Stock Balance Gap` reads all three facts. Orders is its main fact; the shipments part is joined on
  `store_id` and the stock part on `product_id`, each once per key.
- `Order Amount`, `Order Qty`, `Shipped Qty` and `On Hand` are plain sums, one per fact, placed on
  their facts' own views.

The facts' tables are made up; no data is in this folder (offline run only).

## Origin and license

- **Origin.** Written for this benchmark. Every name and every value is made up; nothing comes
  from a customer model or a published sample.
- **License.** No third-party content. The folder is under the repository's licence.

## Expected inventory

`inventory.json` lists the 6 measures by class:

| Class | Count |
|---|---|
| `aggregate` | 4 |
| `cross_fact` | 2 |

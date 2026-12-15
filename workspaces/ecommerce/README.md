# ecommerce

This workspace has one registered notebook, `ai_demo`, and that notebook is
empty: a single code cell with no source.

Most of the workspace is not in this folder. It also holds 489 workspace
files, mostly Python scripts under `ecommerce/`, and a Yeedu export carries
only registered notebooks. See [Workspace files not included](#workspace-files-not-included).

Workspace id 343 on demo.yeedu.io.

## Notebooks

| Notebook | Language | Cluster | What it does |
|---|---|---|---|
| [`ai_demo`](notebooks/ai_demo.ipynb) | Python3 | none assigned | Nothing. It has one empty code cell, and it reads and writes no data. |

## Jobs

None. The workspace has no job configs, and `ecommerce.yeedu` carries none.

## Running it

- **Cluster:** none assigned in `ecommerce.yeedu`.
- **Environment variables and widgets:** none.
- **Packages:** none configured.
- **Order:** there is nothing to run.

## Where the data comes from

The notebook reads no data, so nothing needs to be generated for it.

E-commerce data elsewhere in the repo comes from two notebooks.
[`workspaces/mcp/notebooks/dummy_data_generator.ipynb`](../mcp/notebooks/dummy_data_generator.ipynb)
writes synthetic `ecommerce_sales` tables, and
[`notebooks/data-generators/retail_order_ingest.ipynb`](../../notebooks/data-generators/retail_order_ingest.ipynb)
writes `retail.orders`. Nothing in this workspace uses either one.

## Workspace files not included

As of 2026-12-15 the workspace's file tree holds 489 files. 487 of them are
under `ecommerce/`: about 444 scripts at its top level, plus `child_notebooks/`,
`project/`, `dp-multi-task/`, `summary/`, `Ingestion_workflow/` and
`e-commerce/`. Roughly half are near-duplicate clones (suffixes such as `_dp`,
`_tw`, `_clonedemo`, `_nbx`).

They are deliberately left out of this repo. Some of them contain credentials,
and the clones would add noise without adding content. The scripts among them
that create data are:

- `ecommerce/create_tables.py`: creates seed tables and inserts hard-coded rows.
- `ecommerce/e-commerce/raw_ingestion_chroma.py`: synthesizes 100M orders and
  200M events with `spark.range` for stress testing.
- `ecommerce/dp-multi-task/task1/child_01_seed_dims.py`: seeds small
  `users_dim` and `product_dim` tables.
- `ecommerce/project/10_ingest_bronze.py`: writes a 3-row `customers.json` and
  loads it as `customers_bronze`.

## Notes

- Because cell outputs were stripped on export, the code cells are the whole
  notebook here. `ai_demo` has none with content. Whether it ever had content
  on demo.yeedu.io is unclear from the export.

# medallion_tpcds

A bronze, silver and gold medallion pipeline over generated TPC-DS retail data.
One notebook generates about 10 GB of source data on the driver and lands it as
Hive tables. Three more build the silver and gold layers, and a fifth checks
the result without writing anything. The workspace also keeps four scratch
notebooks from when the pipeline was built: two environment probes and two
prose-cell rendering tests.

The pipeline is documented in
[`notebooks/medallion/README.md`](../../notebooks/medallion/README.md). That
README covers the design, data volumes, cluster limits and run times, so they
are not repeated here. This file covers what is in the workspace and how it
relates to the repo copy.

Workspace id 342 on demo.yeedu.io.

## Notebooks

The pipeline, in run order:

| Step | Notebook | Language | Cluster | What it does |
|---|---|---|---|---|
| 0 | [`00_bronze_generate_and_land`](notebooks/00_bronze_generate_and_land.ipynb) | Python3 | `onprem-l` | Installs `duckdb` on the driver and runs TPC-DS `dsdgen` at `SCALE_FACTOR = 10`. Writes the 24 extracts as Parquet to `/scratch/disk1/medallion/landing`, injects source defects (duplicates, nulls, negative quantities, casing noise), and lands each extract as `bronze_retail.<tpcds table>` (for example `store_sales`, `customer`, `item`) with `_source_system`, `_source_file`, `_batch_id` and `_ingest_ts` columns. Reads no existing tables. |
| 1 | [`01_silver_conform_and_cleanse`](notebooks/01_silver_conform_and_cleanse.ipynb) | Python3 | `onprem-l` | Reads `bronze_retail`. Writes 15 dimensions to `silver_retail`: `dim_date`, `dim_time`, `dim_address`, `dim_customer`, `dim_item`, `dim_store`, `dim_web_site`, `dim_web_page`, `dim_call_center`, `dim_catalog_page`, `dim_warehouse`, `dim_promotion`, `dim_ship_mode`, `dim_return_reason` and `dim_household`. Also writes `fct_sales` (store, catalog and web sales at one grain, partitioned by `sold_year`), `dq_rejects_sales` (quarantined rows with a reason) and `dq_metrics` (overwritten). The staging tables `_stg_sales` and `_stg_sales_dedup` are dropped at the end. |
| 1b | [`01b_silver_facts_returns_inventory`](notebooks/01b_silver_facts_returns_inventory.ipynb) | Python3 | `onprem-l` | Reads `bronze_retail` and `silver_retail.dim_date`. Writes `silver_retail.fct_returns` and `silver_retail.fct_inventory`, then appends its rules to `silver_retail.dq_metrics`. |
| 2 | [`02_gold_business_marts`](notebooks/02_gold_business_marts.ipynb) | Python3 | `onprem-l` | Reads the silver facts and dimensions. Writes 11 tables to `gold_retail`: `kpi_daily_executive`, `agg_sales_by_channel_month`, `agg_store_performance_month`, `agg_product_performance`, `agg_category_trend_month`, `dim_customer_rfm`, `agg_customer_channel_mix`, `agg_promotion_effectiveness`, `agg_returns_by_reason_month`, `agg_inventory_health_weekly` and `agg_category_affinity`. Prints query results from most marts as it builds them. |
| 3 | [`03_verify_medallion`](notebooks/03_verify_medallion.ipynb) | Python3 | `onprem-l` | Read-only. Prints every table in the three databases with row counts, the `dq_metrics` ledger and `dq_rejects_sales` reasons, four business queries answered from `gold_retail` alone, and the batch id traced from bronze to silver to gold. Writes nothing. |

Output from all five is printed tables and progress lines. None of them draws
a chart. The architecture and star-schema diagrams in the markdown cells are
PNGs embedded in the notebooks.

Scratch notebooks, not part of the pipeline:

| Notebook | Language | Cluster | What it does |
|---|---|---|---|
| [`probe_env`](notebooks/probe_env.ipynb) | Python3 | `onprem-l` | Prints the Python and OS versions, disk space on `/`, `/tmp`, `/scratch` and `/scratch/disk1`, the Spark, Hive and S3A configuration, `SHOW DATABASES`, and whether S3A, Delta and Iceberg classes are on the classpath. Then it tests `pip install duckdb` and a DuckDB `dsdgen` run at `sf=0.01`. A code comment says this "decides how TPC-DS data gets generated". Writes no tables. |
| [`probe_write`](notebooks/probe_write.ipynb) | Python3 | `onprem-l` | A code cell, a native markdown cell (a table and a Mermaid block), then another code cell. It tests whether a code cell still runs after a native markdown cell. Despite the name, it writes nothing. |
| [`diag_medallion`](notebooks/diag_medallion.ipynb) | Python3 | `onprem-l` | Notebook 01's introduction wrapped in `display(Markdown(...))`, followed by `print('MD-TEST-OK: code cell ran after prose')`. It tests the prose style the `nb-runnable/` build uses. The text matches notebook 01's first cell, except that the diagrams are loaded from mermaid.ink instead of being embedded. Writes nothing. |
| [`mermaid_md`](notebooks/mermaid_md.ipynb) | Python3 | none assigned | One markdown cell with a Mermaid diagram (Client to Nginx to a Node.js REST API, returning 503 after a container restart) and an empty code cell. It is unrelated to the medallion pipeline. |

## Jobs

None. The workspace has no job configs, and `medallion_tpcds.yeedu` carries
none.

## Running it

- **Cluster:** `onprem-l` (cluster type `YEEDU`) for the pipeline notebooks and
  three of the scratch notebooks. `mermaid_md` has no cluster assigned.
- **Environment variables and widgets:** none. Settings are constants at the
  top of each notebook: `SCALE_FACTOR`, `WORK_DIR` and `DUCKDB_MEM` in 00,
  `KEEP_PCT` and `SKIP_EXISTING` in 01 and 01b, and `SKIP_EXISTING` in 02.
  Spark settings such as `spark.sql.shuffle.partitions` are set in the code
  with `spark.conf.set`, not in the `.yeedu` config.
- **Packages:** none are configured in `medallion_tpcds.yeedu`. Notebook 00
  runs `pip install duckdb` on the driver and DuckDB's `INSTALL tpcds`, so the
  driver must be able to download both.
- **Order:** 00, 01, 01b, 02, 03, one at a time. Each run of 00 mints a new
  `BATCH_ID`, and silver and gold skip tables already built for the current
  batch. Re-running 00 therefore means re-running 01, 01b and 02. CLI commands,
  run limits and the resume behaviour are in
  [Running them](../../notebooks/medallion/README.md#running-them).

## Where the data comes from

[`00_bronze_generate_and_land`](notebooks/00_bronze_generate_and_land.ipynb),
in this folder, generates all of it. It downloads no dataset. Every other
pipeline notebook reads only tables written by an earlier step, so every input
has a generator in the repo.

[`notebooks/data-generators/tpcds_retail_ingest.ipynb`](../../notebooks/data-generators/tpcds_retail_ingest.ipynb)
also generates TPC-DS data, but at scale factor 1 into a `commerce` database.
Nothing in this workspace reads it.

## Notes

- **These are the `nb/` build.** The five pipeline notebooks match
  [`notebooks/medallion/nb/`](../../notebooks/medallion/nb/) cell for cell.
  Code and markdown are identical once trailing whitespace is stripped. The
  files are not byte-identical: the differences are outside the cells. The
  code also matches
  [`notebooks/medallion/nb-runnable/`](../../notebooks/medallion/nb-runnable/),
  which carries the same prose as extra `display(Markdown(...))` code cells
  instead of markdown cells.
- **A headless CLI run of these copies fails.** `yeedu notebook start` sends
  native markdown cells to the Python kernel, which raises a `SyntaxError`
  (see [Prose cells: two builds](../../notebooks/medallion/README.md#prose-cells-two-builds)).
  Run them from the notebook UI, or push the `nb-runnable/` build to run from
  the CLI.
- **Edit the sources, not these copies.** The pipeline is built from
  [`notebooks/medallion/src/`](../../notebooks/medallion/src/) by `build.py`.
- **Notebook 00 deletes `/scratch/disk1/medallion` on the driver** at the
  start of every run before it generates new data.
- **`probe_env` prints cluster configuration.** Its output includes the S3A
  endpoint, Hive metastore URIs and the first four characters of
  `fs.s3a.access.key`. Do not share that output.
- The four scratch notebooks exist only in this workspace export. They are not
  under `notebooks/medallion/`.

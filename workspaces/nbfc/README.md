# nbfc

Lending analytics for a fictional non-banking financial company (NBFC), Sahyadri Demonstration Finance
Limited, which makes personal, vehicle and MSME loans. The source is a deliberately dirty Postgres copy of
its operational systems: 12 systems and 27 tables, from CRM leads and KYC through origination, the loan
book, auto-debits and the general ledger to two data warehouses. The pipeline copies it unchanged into
the Hive metastore. Silver types everything, gives it business names, ties each borrower's five system
IDs to one customer, and cures ten classes of planted defects. Gold builds ten marts for reporting and BI.
The marts cover portfolio, asset quality in the RBI buckets, bounces, collection efficiency, a customer
360, loan economics, ledger reconciliations and a data-quality scorecard. At the reporting date, 31 March
2025, the book is 10,000 loans and ₹485.61 crore outstanding, collection efficiency is 78.77%, all eight
reconciliations tie, and 3,232 defects are logged and cured.

## Flow

```mermaid
flowchart LR
    pg[("Postgres<br>nbfc10k_dirty")] --> b["nbfc_01_bronze<br>bronze_nbfc, audit_nbfc"]
    b --> s["nbfc_02_silver<br>silver_nbfc"]
    s --> g["nbfc_03_gold<br>gold_nbfc"]
    g --> v["nbfc_04_validate"]
    g --> d["nbfc_05_gold_dashboard"]
    g -.-> e["nbfc_06_gold_explore (SQL, ad hoc)"]
```

`audit_nbfc` is the source's answer key. No table is built from it. The check cells at the end of
`nbfc_02_silver` and `nbfc_03_gold` read it, and so does `nbfc_04_validate`.

## Notebooks

All six live in [`pipelines/nbfc/notebooks/`](pipelines/nbfc/notebooks/). Language and cluster come from
`nbfc.yeedu`. Table names are as the code writes them: Hive metastore `database.table`, with no catalog
prefix.

| # | Notebook | Language | Cluster | What it does |
|---|---|---|---|---|
| 1 | [`nbfc_01_bronze`](pipelines/nbfc/notebooks/nbfc_01_bronze.ipynb) | Python3 | `onprem-s` | Copies every Postgres table, unchanged, into `bronze_nbfc` and `audit_nbfc`; reconciles row counts |
| 2 | [`nbfc_02_silver`](pipelines/nbfc/notebooks/nbfc_02_silver.ipynb) | Python3 | `onprem-s` | Types, renames, conforms and cures the raw systems into one lending model in `silver_nbfc` |
| 3 | [`nbfc_03_gold`](pipelines/nbfc/notebooks/nbfc_03_gold.ipynb) | Python3 | `onprem-s` | Builds ten business marts in `gold_nbfc` and checks them against the answer key |
| 4 | [`nbfc_04_validate`](pipelines/nbfc/notebooks/nbfc_04_validate.ipynb) | Python3 | `onprem-s` | Re-checks bronze, silver and gold; fails the run on any mismatch |
| 5 | [`nbfc_05_gold_dashboard`](pipelines/nbfc/notebooks/nbfc_05_gold_dashboard.ipynb) | Python3 | `onprem-s` | Charts twelve business questions from `gold_nbfc` |
| 6 | [`nbfc_06_gold_explore`](pipelines/nbfc/notebooks/nbfc_06_gold_explore.ipynb) | SQL | `onprem-s` | Ad hoc: 19 analyst questions, one `SELECT` each over `gold_nbfc` |

### nbfc_01_bronze

- **Reads:** Postgres `nbfc10k_dirty`: every base table outside `pg_catalog` and `information_schema`,
  found through `information_schema.tables`, plus `_catalog.tables` for table descriptions.
- **Writes:** `bronze_nbfc.<schema>_<table>` for each of the 27 source tables (for example
  `lms_legacy.loan_mstr` becomes `bronze_nbfc.lms_legacy_loan_mstr`), `bronze_nbfc.catalog_tables`, and
  `audit_nbfc.<table>` for the five `_ground_truth` tables.
- Full reload as Parquet. Every column stays `STRING`, and source table names stay as the source systems
  wrote them (`cust_mstr`, `sanc_amt`). Keeps the source audit columns `_row_id`, `_batch_id` and
  `_loaded_at`; adds `_ingested_at` and `_source`; sets the table comment and lineage table properties.
- Drops any table in `bronze_nbfc` or `audit_nbfc` that no longer matches a source table, for example one
  left from an earlier naming scheme.
- Compares every table's row count with Postgres and fails on any mismatch. Expected total: 630,420 rows
  across the 27 source tables.

### nbfc_02_silver

- **Reads:** `bronze_nbfc.mdm_party_parties`, `bronze_nbfc.mdm_party_addresses`,
  `bronze_nbfc.mdm_party_crosswalk`, `bronze_nbfc.crm_sales_leads`, `bronze_nbfc.kyc_ops_customers`,
  `bronze_nbfc.kyc_ops_documents`, `bronze_nbfc.kyc_ops_proprietor_businesses`,
  `bronze_nbfc.los_applications`, `bronze_nbfc.los_decisions`, `bronze_nbfc.los_key_facts`,
  `bronze_nbfc.los_vehicle_collateral`, `bronze_nbfc.lms_legacy_cust_mstr`,
  `bronze_nbfc.lms_legacy_loan_mstr`, `bronze_nbfc.lms_legacy_repayment_schedule`,
  `bronze_nbfc.lms_legacy_receipts`, `bronze_nbfc.org_nbfc_branches`, `bronze_nbfc.org_nbfc_products`,
  `bronze_nbfc.payments_nach_mandates`, `bronze_nbfc.payments_nach_presentations`,
  `bronze_nbfc.finance_gl_journal_lines`, `bronze_nbfc.collections_cases`,
  `bronze_nbfc.service_crm_tickets`, `bronze_nbfc.edw_legacy_fact_loan_snapshot`,
  `bronze_nbfc.edw_next_fact_portfolio_monthly`, `bronze_nbfc.catalog_tables`. The final check cell also
  reads `audit_nbfc.loans`, `audit_nbfc.schedules`, `audit_nbfc.payments`, `audit_nbfc.borrowers` and
  `audit_nbfc.issue_log`.
- **Writes (20 tables):** dimensions `silver_nbfc.dim_customer`, `silver_nbfc.dim_branch`,
  `silver_nbfc.dim_product`, `silver_nbfc.dim_date`, `silver_nbfc.dim_vehicle`,
  `silver_nbfc.dim_msme_business`; facts `silver_nbfc.fact_lead`, `silver_nbfc.fact_application`,
  `silver_nbfc.fact_loan`, `silver_nbfc.fact_emi_schedule`, `silver_nbfc.fact_receipt`,
  `silver_nbfc.fact_nach_presentation`, `silver_nbfc.fact_gl_journal_line`,
  `silver_nbfc.fact_collection_case`, `silver_nbfc.fact_service_ticket`, `silver_nbfc.fact_kyc_document`;
  warehouse feeds `silver_nbfc.fact_edw_legacy_loan_snapshot`,
  `silver_nbfc.fact_edw_next_portfolio_monthly`; and `silver_nbfc.ref_source_catalog`,
  `silver_nbfc.dq_exceptions`.
- Pivots the MDM crosswalk into a key map, so every table refers to a person by one `customer_id` (the
  MDM party ID). `dim_customer` takes name, date of birth, PAN and address from the MDM golden record.
- Types text into `DATE`, `DECIMAL(18,2)`, `INT` and `BOOLEAN` with each system's own date format, strips
  the ₹ sign and Indian digit grouping from amounts, and converts the new warehouse's lakh to rupees.
- Maps asset classes from LMS (`STD`, `S0`–`S2`, `NPA`) and collections (`SMA0`–`SMA2`) to
  `STANDARD`, `SMA-0`, `SMA-1`, `SMA-2`, `NPA`.
- Cures the ten planted defect classes and logs each repair in `dq_exceptions` with the raw value, the
  cured value and the action: `NAME_VARIANT`, `STATUS_CONFLICT`, `NULL_CHAOS`, `INVALID_PAN`,
  `PIN_STATE_MISMATCH`, `ORPHAN_FK`, `DATE_FORMAT_DRIFT`, `AMOUNT_FORMAT_DRIFT`, `DUPLICATE_LOAD`
  (re-loaded receipts, first copy kept) and `MISSING_METADATA`.
- Ends with structure checks (row counts equal the answer key, unique loan and receipt IDs, every loan
  has a customer, every PAN well formed). It then scores `dq_exceptions` against `audit_nbfc.issue_log`:
  every planted defect found at the exact row, cured to the original value, and no false alarms. It
  asserts on both.

### nbfc_03_gold

- **Reads:** `silver_nbfc.fact_loan`, `silver_nbfc.dim_branch`, `silver_nbfc.dim_product`,
  `silver_nbfc.dim_customer`, `silver_nbfc.dim_vehicle`, `silver_nbfc.dim_msme_business`,
  `silver_nbfc.fact_application`, `silver_nbfc.fact_emi_schedule`, `silver_nbfc.fact_receipt`,
  `silver_nbfc.fact_nach_presentation`, `silver_nbfc.fact_gl_journal_line`,
  `silver_nbfc.fact_collection_case`, `silver_nbfc.fact_service_ticket`, `silver_nbfc.fact_kyc_document`,
  `silver_nbfc.fact_edw_legacy_loan_snapshot`, `silver_nbfc.fact_edw_next_portfolio_monthly`,
  `silver_nbfc.dq_exceptions`. Also row counts of seven `bronze_nbfc` tables as the scorecard's
  denominators, and `audit_nbfc.loans` in the final check cell.
- **Writes (10 tables):** `gold_nbfc.agg_kpi_summary`, `gold_nbfc.agg_portfolio_snapshot`,
  `gold_nbfc.agg_asset_quality`, `gold_nbfc.agg_disbursal_cohort_month`,
  `gold_nbfc.agg_bounce_by_instalment`, `gold_nbfc.agg_collection_efficiency`,
  `gold_nbfc.agg_customer_360`, `gold_nbfc.agg_loan_economics`, `gold_nbfc.agg_gl_reconciliation`,
  `gold_nbfc.agg_dq_scorecard`.
- Bounce rate is the share of auto-debit attempts returned unpaid. Collection efficiency is cash received
  ÷ EMI due up to the reporting date. Loan economics counts interest received, processing fees excluding
  GST, and the interest that fell due but was not received. It does not compute profit, as the source has
  no cost data.
- `agg_gl_reconciliation` holds eight checks that must show zero difference: the trial balance, ledger
  loan principal against the loan book, both warehouses against the loan book (outstanding, and the new
  warehouse's NPA count), cash disbursed against the key facts statements, cash collected against
  receipts, and receipts against successful auto-debits.
- Ends with checks against the answer key and the reported figures (₹485.61 crore outstanding, ₹558.62
  crore sanctioned, 78.77% collection efficiency, bounce rate 11.1% at instalment 1 and 37.4% at 5,
  ledger tie-outs, no reconciliation breaks) and asserts on them.

### nbfc_04_validate

- **Reads:** `bronze_nbfc`, `silver_nbfc`, `gold_nbfc` and `audit_nbfc`. Writes nothing.
- Bronze: 28 tables in `bronze_nbfc` and the 5 answer-key tables in `audit_nbfc`; 630,420 source rows;
  every column still `STRING`.
- Silver: 20 tables; loans, schedules, receipts and customers match the answer key's counts; no duplicate
  loan or receipt IDs; every loan has a customer; `dq_exceptions` and `audit_nbfc.issue_log` match in both
  directions.
- Gold: 10 tables; 10,000 loans and customers; ₹485.61 crore outstanding and ₹558.62 crore sanctioned;
  78.77% collection efficiency; 3,232 defects resolved; asset classes STANDARD 6,476, SMA-0 1,140, SMA-1
  1,327, SMA-2 781, NPA 276; bounce rate 11.1% → 37.4% over instalments 1–5; all 8 reconciliations OK;
  one customer-360 row per customer.
- Ends with an `assert`, so the run fails if any check fails.

### nbfc_05_gold_dashboard

- **Reads:** `gold_nbfc.agg_kpi_summary`, `gold_nbfc.agg_portfolio_snapshot`, `gold_nbfc.agg_asset_quality`,
  `gold_nbfc.agg_disbursal_cohort_month`, `gold_nbfc.agg_bounce_by_instalment`,
  `gold_nbfc.agg_collection_efficiency`, `gold_nbfc.agg_customer_360`, `gold_nbfc.agg_gl_reconciliation`,
  `gold_nbfc.agg_dq_scorecard`. Writes nothing.
- Twelve sections, each a question from someone at the lender: board headline tiles; the book by state
  and product; asset quality; NPA hotspots; the bounce curve; collection efficiency; vintage analysis; a
  collections calling list; SMA-2 loans close to NPA; a customer 360 for one borrower; the ledger
  tie-out; data defects.
- Fails the run if it did not draw 11 figures or any gold table came back empty.

### nbfc_06_gold_explore

- **Reads:** `gold_nbfc.agg_kpi_summary`, `gold_nbfc.agg_portfolio_snapshot`, `gold_nbfc.agg_customer_360`,
  `gold_nbfc.agg_asset_quality`, `gold_nbfc.agg_collection_efficiency`,
  `gold_nbfc.agg_disbursal_cohort_month`, `gold_nbfc.agg_bounce_by_instalment`,
  `gold_nbfc.agg_gl_reconciliation`, `gold_nbfc.agg_dq_scorecard`. Writes nothing.
- A SQL notebook: 19 questions, Q1–Q19, across orientation, portfolio, risk, collections, cohorts, and
  finance and data trust. Each is a single `SELECT` (or `SHOW TABLES`) over gold.

## Jobs

`nbfc.yeedu` also carries three job configs. All are Yeedu "Custom Code" jobs in Python 3 on `onprem-s`,
and none is needed to run the notebook pipeline above.

| Job | Runs | Packages |
|---|---|---|
| `nbfc_01_bronze_pyjob_superseded` | `/files/pipelines/nbfc/bronze_ingest.py` | `org.postgresql:postgresql:42.6.0`, `org.apache.hadoop:hadoop-aws:3.2.4` |
| `job_file_path` | `file:///files/pipelines/nbfc/smoke_jdbc.py` | none |
| `nbfc_00_smoke_jdbc` | `/pipelines/nbfc/smoke_jdbc.py` | `org.postgresql:postgresql:42.6.0`, `org.apache.hadoop:hadoop-aws:3.2.4` |

None sets job arguments, Spark conf, memory, cores or a timeout, and `max_concurrency` is 0 in all three.

The workspace export carries job configs only, not the files they run. Copies of the two scripts were
added to this folder separately, next to the notebooks:
[`pipelines/nbfc/bronze_ingest.py`](pipelines/nbfc/bronze_ingest.py) and
[`pipelines/nbfc/smoke_jdbc.py`](pipelines/nbfc/smoke_jdbc.py).

- `smoke_jdbc.py` checks that the cluster can reach the source. It connects as `bronze_reader`, counts
  the rows of `lms_legacy.loan_mstr`, prints whether `NBFC_PG_READER_PASSWORD` is set (not its value) and
  lists the Hive databases. Two jobs run it; they differ in the path form and in whether they request the
  Postgres driver package.
- `bronze_ingest.py` is a script version of nbfc_01, and the job name marks it superseded. It
  writes `bronze_nbfc.<schema>__<table>` and `bronze_nbfc.catalog__tables`, with a double underscore,
  while silver reads the single-underscore names nbfc_01 writes. It does not drop stale tables.

## Running it

**Cluster:** `onprem-s` for every notebook. The notebook configs in `nbfc.yeedu` set no Spark conf,
packages, jars or resources. Silver and gold set 8 shuffle partitions themselves.

**Environment variables:**

| Variable | Read by | What it is for | Default |
|---|---|---|---|
| `NBFC_PG_URL` | nbfc_01 | JDBC URL of the Postgres source. The database name is taken from its last path segment | A JDBC URL for `nbfc10k_dirty` on port 55432 of a private-network host, hard-coded in the notebook |
| `NBFC_PG_USER` | nbfc_01 | Postgres user | `bronze_reader` |
| `NBFC_PG_READER_PASSWORD` | nbfc_01 | Password for that user | none, required |

The bronze notebook's markdown says `NBFC_PG_READER_PASSWORD` comes from a workspace secret. No
credentials are stored in this folder. The warehouse path (`s3a://warehouse`) and the reporting date
(`2025-03-31`) are hard-coded constants, not variables.

**Packages:**

- nbfc_01 reads Postgres through Spark's JDBC source with `org.postgresql.Driver`. The `.yeedu` lists no
  packages for any notebook, so the driver has to be on the cluster already. How `onprem-s` provides it
  is unclear from the export. The job configs above request it explicitly as
  `org.postgresql:postgresql:42.6.0`.
- Every notebook uses `enableHiveSupport()`, so the cluster needs a Hive metastore and write access to
  `s3a://warehouse`.
- nbfc_05 runs `pip install "matplotlib<3.10" "pandas<2.3" "numpy<2" "pyarrow<18"` at the start of every
  run, into the cluster's own Python environment.

**Run order:** nbfc_01 → nbfc_02 → nbfc_03 → nbfc_04 → nbfc_05. nbfc_06 any time after nbfc_03. Every
table is written with overwrite, so re-running from nbfc_01 rebuilds all layers.

## Where the data comes from

The source is the Postgres database `nbfc10k_dirty`, read through the read-only role `bronze_reader`.
nbfc_01 copies whatever base tables exist. The code reads 24 of the 27 source tables by name downstream:

| Source system | Bronze tables |
|---|---|
| Customer master (MDM) | `mdm_party_parties`, `mdm_party_addresses`, `mdm_party_crosswalk` |
| CRM sales | `crm_sales_leads` |
| KYC operations | `kyc_ops_customers`, `kyc_ops_documents`, `kyc_ops_proprietor_businesses` |
| Loan origination (LOS) | `los_applications`, `los_decisions`, `los_key_facts`, `los_vehicle_collateral` |
| Loan management (LMS, legacy) | `lms_legacy_cust_mstr`, `lms_legacy_loan_mstr`, `lms_legacy_repayment_schedule`, `lms_legacy_receipts` |
| Branches and products | `org_nbfc_branches`, `org_nbfc_products` |
| Auto-debit (NACH) payments | `payments_nach_mandates`, `payments_nach_presentations` |
| General ledger | `finance_gl_journal_lines` |
| Collections | `collections_cases` |
| Customer service | `service_crm_tickets` |
| Old warehouse | `edw_legacy_fact_loan_snapshot` |
| New warehouse | `edw_next_fact_portfolio_monthly` |

The MDM crosswalk also names `edw_legacy.dim_customer` and `edw_next.dim_borrower` as sources of customer
IDs. Silver uses those names only as labels in the key map; it does not read the tables.

Two more schemas sit alongside the source systems:

- `_catalog.tables`: the source's own description, grain and source IDs for each table. Some
  descriptions are missing on purpose; that is the `MISSING_METADATA` defect.
- `_ground_truth`: the answer key, copied to `audit_nbfc.borrowers`, `audit_nbfc.loans`,
  `audit_nbfc.payments`, `audit_nbfc.schedules` and `audit_nbfc.issue_log`. It records the expected
  borrowers, loans, schedules and payments, and every planted defect with its original value.

The data is synthetic: the lender is described as fictional, and the defects are planted and listed in
`_ground_truth`. **The generator that creates and loads `nbfc10k_dirty` is not in this repo.** Nothing
under `notebooks/data-generators/`, `pipelines/`, `automation/` or `workspaces/` writes to it, and who
created the database is unclear from the code.

## Notes

- `NBFC_PG_URL` defaults to a private (10.x) address, so the default works only from a network that can
  reach that host. `smoke_jdbc.py` and `bronze_ingest.py` carry the same default, and `smoke_jdbc.py`
  also hard-codes the user `bronze_reader`. Set `NBFC_PG_URL` anywhere else.
- Running the superseded `bronze_ingest.py` job after the notebooks adds a second, double-underscore set
  of tables to `bronze_nbfc`. nbfc_04's 28-table check then fails until the next nbfc_01 run drops them
  as stale.
- The three job configs give the script path in three different forms (`/files/...`, `file:///files/...`,
  `/pipelines/...`). Which form the workspace resolves is unclear from the export.
- nbfc_04's checks and nbfc_03's final checks hard-code figures from this exact dataset (630,420 rows,
  10,000 loans, ₹485.61 crore, 3,232 defects and so on). Against any other version of the source they
  fail. nbfc_02's checks compare with the answer key rather than fixed numbers, and nbfc_01's row-count
  check compares with Postgres live.
- nbfc_05 reinstalls its libraries into the cluster's shared Python on every run. The insurance and
  pharma dashboards install into a private folder instead, so that other notebooks on the cluster cannot
  change those libraries underneath them. pip must be able to download the four libraries.
- nbfc_02 and nbfc_03 count failed checks rather than collecting them. A code comment in both says
  `collect()` to Python can hang on the Yeedu Turbo engine.

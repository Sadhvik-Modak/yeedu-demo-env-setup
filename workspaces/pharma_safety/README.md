# pharma_safety

Pharmacovigilance signal detection for a fictional pharma company's drug safety team. The source is a
deliberately dirty Postgres copy of the team's systems: the global safety database, the
medical-information call centre, a licensing partner's E2B feed, literature screening, the product master
and the coding dictionary. The pipeline copies it unchanged into the Hive metastore. Silver keeps the
latest version of each case, removes cases reported twice, and codes drug names and reaction text. Gold
runs disproportionality statistics (PRR, ROR, chi-square) on every product–reaction pair, quarter by
quarter. Of 65,500 reports, 61,700 are distinct cases. Five product–reaction pairs are flagged as signals.
One of them, Zelvoratin → Hepatotoxicity, is emerging: it was first flagged in 2024-Q3. The data runs to
2025-Q2.

## Flow

```mermaid
flowchart LR
    pg[("Postgres<br>pv_safety_dirty")] --> b["pv_01_bronze<br>bronze_pv, audit_pv"]
    b --> s["pv_02_silver<br>silver_pv"]
    s --> g["pv_03_gold<br>gold_pv"]
    g --> v["pv_04_validate"]
    g --> d["pv_05_dashboard"]
    g -.-> e["pv_explore (ad hoc)"]
```

`audit_pv` is the source's answer key. Only `pv_04_validate` reads it.

## Notebooks

All six live in [`pipelines/pharma/notebooks/`](pipelines/pharma/notebooks/). Language and cluster come
from `pharma_safety.yeedu`. Table names are as the code writes them: Hive metastore `database.table`,
with no catalog prefix.

| # | Notebook | Language | Cluster | What it does |
|---|---|---|---|---|
| 1 | [`pv_01_bronze`](pipelines/pharma/notebooks/pv_01_bronze.ipynb) | Python3 | `onprem-s` | Copies every Postgres table, unchanged, into `bronze_pv` and `audit_pv`; reconciles row counts |
| 2 | [`pv_02_silver`](pipelines/pharma/notebooks/pv_02_silver.ipynb) | Python3 | `onprem-s` | Latest case versions, de-duplication across sources, drug and reaction coding, into `silver_pv` |
| 3 | [`pv_03_gold`](pipelines/pharma/notebooks/pv_03_gold.ipynb) | Python3 | `onprem-s` | Disproportionality per product–reaction pair and quarter, signal flags and committee KPIs in `gold_pv` |
| 4 | [`pv_04_validate`](pipelines/pharma/notebooks/pv_04_validate.ipynb) | Python3 | `onprem-s` | Re-checks bronze, silver and gold against the answer key; fails the run on any mismatch |
| 5 | [`pv_05_dashboard`](pipelines/pharma/notebooks/pv_05_dashboard.ipynb) | Python3 | `onprem-s` | Charts the safety committee's signal review pack from `gold_pv` |
| - | [`pv_explore`](pipelines/pharma/notebooks/pv_explore.ipynb) | Python3 | `onprem-s` | Ad hoc: three pairs that look like signals in the raw data, and why they are not |

### pv_01_bronze

- **Reads:** Postgres `pv_safety_dirty`: every base table outside `pg_catalog` and `information_schema`,
  found through `information_schema.tables`, plus `_catalog.tables` for table descriptions.
- **Writes:** `bronze_pv.<schema>_<table>` for each of the 12 source tables (for example
  `safety_db.case_versions` becomes `bronze_pv.safety_db_case_versions`), `bronze_pv.catalog_tables`, and
  `audit_pv.<table>` for the six `_ground_truth` tables.
- Full reload as Parquet. Every column stays `STRING`. Keeps the source audit columns `_row_id`,
  `_batch_id` and `_loaded_at`; adds `_ingested_at` and `_source`; sets the table comment and lineage
  table properties.
- Drops any table in `bronze_pv` or `audit_pv` that no longer matches a source table.
- Compares every table's row count with Postgres and fails on any mismatch. Expected total: 388,120 rows
  across the 12 source tables.

### pv_02_silver

- **Reads:** `bronze_pv.safety_db_cases`, `bronze_pv.safety_db_case_versions`, `bronze_pv.safety_db_drugs`,
  `bronze_pv.safety_db_reactions`, `bronze_pv.callcentre_intake`, `bronze_pv.partner_e2b_reports`,
  `bronze_pv.literature_hits`, `bronze_pv.product_master_products`, `bronze_pv.product_master_synonyms`,
  `bronze_pv.dictionary_llt`, `bronze_pv.dictionary_pt`, `bronze_pv.dictionary_soc`.
- **Writes:** `silver_pv.ref_product`, `silver_pv.ref_term`, `silver_pv.fact_case`,
  `silver_pv.case_report_map`, `silver_pv.fact_case_drug`, `silver_pv.fact_case_reaction`,
  `silver_pv.dq_exceptions`.
- Keeps only the highest `version_no` of each safety-database case, with that version's drug and reaction
  lines.
- Normalises drug text (lower case, dose and form such as `20 mg` or `tablets` removed) and maps it to a
  product through the product master's known spellings. Normalises reaction verbatims and codes them
  through the dictionary to a preferred term and organ class. Asserts that no normalised spelling or
  verbatim maps to two different products or terms.
- Parses dates in four formats (partial dates such as `2024-03` become null), sex codes, and ages given
  in years or months, including the E2B unit codes. Ages outside 0–120 become null. A blank seriousness
  flag becomes `Y` when seriousness criteria are present and `N` otherwise.
- Treats a call-centre or partner report as a duplicate of a safety-database case when it carries that
  case's safety case reference or worldwide case ID, or when its match key is identical: first suspect
  product, onset date, sex, age and country. The safety-database case wins; every report and the case it
  belongs to are kept in `case_report_map`.
- Keeps suspect, interacting and concomitant roles. A case counts each product and each term once.
- Logs every defect found in `silver_pv.dq_exceptions`: duplicate cases, impossible ages, missing
  seriousness, non-ISO dates, orphan drug lines, misspelled or unmapped drugs, unmapped verbatims.

### pv_03_gold

- **Reads:** `silver_pv.fact_case`, `silver_pv.fact_case_drug`, `silver_pv.fact_case_reaction`,
  `silver_pv.ref_product`, `silver_pv.ref_term`, `silver_pv.case_report_map`, `silver_pv.dq_exceptions`.
- **Writes:** `gold_pv.signal_by_quarter`, `gold_pv.signal_stats`, `gold_pv.signal_cases`,
  `gold_pv.soc_by_quarter`, `gold_pv.kpi_summary`, `gold_pv.dq_scorecard`.
- For each product and reaction, splits the distinct cases four ways and computes PRR, ROR with a 95%
  confidence interval, and chi-square with Yates' correction. Suspect and interacting products count;
  concomitant ones do not.
- A pair is a signal when it has at least 3 cases, PRR ≥ 2 and chi-square ≥ 4 (the Evans criteria).
- Repeats the statistics on the cumulative data at every quarter end (`signal_by_quarter`). A signal is
  `emerging` when it first crossed the thresholds in the last four quarters and `established` otherwise.
- `signal_cases` lists the cases behind each signal with time to onset: days from the first suspect dose
  to the reaction.

### pv_04_validate

- **Reads:** `bronze_pv`, `silver_pv`, `gold_pv` and `audit_pv`. Writes nothing.
- Bronze: 13 tables in `bronze_pv` and the 6 answer-key tables in `audit_pv`; 388,120 source rows; every
  column still `STRING`.
- Silver: `fact_case` matches the answer key row for row on source, receipt date, age, sex, country and
  seriousness, with no duplicate `case_key`; the 3,800 duplicate reports are exactly the planted ones,
  matched to the right case by the right rule; drug lines and reaction lines match; `dq_exceptions`
  equals `audit_pv.issue_log`.
- Gold: 6 tables; the flagged pairs are exactly the 5 planted signals, each with the answer key's case
  count, PRR, ROR, lower confidence bound and chi-square; the planted noise pairs are not flagged;
  `kpi_summary` shows 65,500 reports, 3,800 duplicates, 61,700 distinct cases, 5 signals and 1 emerging;
  the emerging one is Zelvoratin → Hepatotoxicity, first flagged in 2024-Q3; no negative time to onset.
- Ends with an `assert`, so the run fails if any check fails.

### pv_05_dashboard

- **Reads:** `gold_pv.kpi_summary`, `gold_pv.signal_stats`, `gold_pv.signal_by_quarter`,
  `gold_pv.signal_cases`, `gold_pv.soc_by_quarter`, `gold_pv.dq_scorecard`. Writes nothing.
- Seven sections, each a question from someone on the safety team: headline tiles; the 12 strongest
  pairs by ROR with confidence intervals; the Zelvoratin liver signal quarter by quarter; time to onset
  by signal; cases by organ class and quarter; the serious Zelvoratin cases to review first; data defects
  by type.

### pv_explore

- **Reads:** `gold_pv.signal_stats`, `silver_pv.fact_case_drug`, `silver_pv.fact_case_reaction`,
  `silver_pv.ref_product`, `silver_pv.ref_term`, `silver_pv.case_report_map`,
  `bronze_pv.product_master_synonyms`, `bronze_pv.dictionary_llt`, `bronze_pv.safety_db_drugs`,
  `bronze_pv.safety_db_reactions`, `bronze_pv.safety_db_case_versions`. Writes nothing.
- Three pairs a reviewer of the raw systems would raise: Glucavant → Nausea (92 cases, but PRR about 1),
  Ostelira → Pancreatitis (six reports that are two patients, each reported three times), and
  Vexamine → Rhabdomyolysis (twelve cases mention it, but in nine the follow-up recoded it to myalgia).

## Jobs

`pharma_safety.yeedu` carries no job configs.

## Running it

**Cluster:** `onprem-s` for every notebook. The notebook configs in `pharma_safety.yeedu` set no Spark
conf, packages, jars or resources. Silver and gold set 8 shuffle partitions themselves.

**Environment variables:**

| Variable | Read by | What it is for | Default |
|---|---|---|---|
| `PV_PG_URL` | pv_01 | JDBC URL of the Postgres source. The database name is taken from its last path segment | none, required |
| `PV_PG_USER` | pv_01 | Postgres user | `pv_reader` |
| `PV_PG_READER_PASSWORD` | pv_01 | Password for that user | none, required |
| `PV_WAREHOUSE` | pv_01, pv_02, pv_03 | Base path for each layer's `CREATE DATABASE ... LOCATION '<path>/<db>.db'` | `s3a://warehouse` |

The bronze notebook's markdown says `PV_PG_URL` and `PV_PG_READER_PASSWORD` come from workspace secrets.
No credentials are stored in this folder.

**Packages:**

- pv_01 reads Postgres through Spark's JDBC source with `org.postgresql.Driver`. The `.yeedu` lists no
  packages for any notebook, so the driver has to be on the cluster already. How `onprem-s` provides it
  is unclear from the export.
- Every notebook uses `enableHiveSupport()`, so the cluster needs a Hive metastore and write access to
  `PV_WAREHOUSE`.
- pv_05 installs `matplotlib<3.10`, `pandas<2.3`, `numpy<2` and `pyarrow<18` with
  `pip install --target /scratch/disk1/pv-pylibs` when matplotlib is not already in that folder, then
  puts the folder first on `sys.path`.

**Run order:** pv_01 → pv_02 → pv_03 → pv_04 → pv_05. pv_explore any time after pv_03. Every table is
written with overwrite, so re-running from pv_01 rebuilds all layers.

## Where the data comes from

The source is the Postgres database `pv_safety_dirty`, read through the read-only role `pv_reader`.
pv_01 copies whatever base tables exist. The code reads all 12 source tables by name downstream:

| Source system | Bronze tables |
|---|---|
| Global safety database | `safety_db_cases`, `safety_db_case_versions`, `safety_db_drugs`, `safety_db_reactions` |
| Medical-information call centre | `callcentre_intake` |
| Licensing partner's E2B feed | `partner_e2b_reports` |
| Literature screening | `literature_hits` |
| Product master | `product_master_products`, `product_master_synonyms` |
| Coding dictionary | `dictionary_llt`, `dictionary_pt`, `dictionary_soc` |

Two more schemas sit alongside the source systems:

- `_catalog.tables`: the source's own description and grain for each table.
- `_ground_truth`: the answer key, copied to `audit_pv.cases`, `audit_pv.case_drugs`,
  `audit_pv.case_reactions`, `audit_pv.duplicates`, `audit_pv.issue_log` and `audit_pv.signals`. It
  records every planted defect and duplicate, the expected cases and lines, and the planted signal and
  noise pairs with their expected statistics.

The data is synthetic: the company is described as fictional, and the defects, duplicates and signals are
planted and listed in `_ground_truth`. **The generator that creates and loads `pv_safety_dirty` is not in
this repo.** Nothing under `notebooks/data-generators/`, `pipelines/`, `automation/` or `workspaces/`
writes to it, and who created the database is unclear from the code.
`notebooks/data-generators/fda_adverse_event_ingest.ipynb` is a separate demo that pulls public openFDA
adverse event reports; it does not feed this pipeline.

## Notes

- pv_04's checks are pinned to this exact dataset: it hard-codes 388,120 source rows, 13 bronze tables,
  3,800 duplicates, 61,700 cases, 5 signals and the Zelvoratin result. Against any other version of the
  source it fails. pv_01's row-count check compares with Postgres live, so it does not depend on the
  totals.
- pv_05's library folder `/scratch/disk1/pv-pylibs` is hard-coded, unlike the insurance dashboard, which
  reads it from `CF_PYLIBS`. It must be writable on the cluster, and pip must be able to download the
  four libraries on the first run.
- pv_05 sections 3 and 6 and all of pv_explore filter on product and reaction names from this dataset
  (Zelvoratin, Glucavant, Ostelira, Vexamine).
- pv_explore re-implements silver's drug and verbatim normalisation for its third section. A change to
  those rules in pv_02 has to be copied there.

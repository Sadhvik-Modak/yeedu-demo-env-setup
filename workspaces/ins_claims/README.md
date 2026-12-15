# ins_claims

Claims fraud detection for a fictional motor and home insurer, Narmada Demonstration General Insurance.
The source is a deliberately dirty Postgres copy of the insurer's operational systems: policy admin, first
notice of loss (FNOL) from the app and the call centre, the claims register, the claim-party registry, the
garage invoicing portal and payments. The pipeline copies it unchanged into the Hive metastore. Silver
resolves people, duplicate reports and inconsistent formats. Gold links policies that share personal
identifiers and scores every claim. The output is a referral list for the special investigations unit
(SIU): 203 claims, where the insurer's old rules engine flags 5,063. The list covers 3 fraud rings, 1
overcharging garage, 1 mule account and 12 incidents paid twice. Claims run to 30 June 2025.

## Flow

```mermaid
flowchart LR
    pg[("Postgres<br>cf_claims_dirty")] --> b["cf_01_bronze<br>bronze_cf, audit_cf"]
    b --> s["cf_02_silver<br>silver_cf"]
    s --> g["cf_03_gold<br>gold_cf"]
    g --> v["cf_04_validate"]
    g --> d["cf_05_dashboard"]
    g -.-> e["cf_explore (ad hoc)"]
```

`audit_cf` is the source's answer key. Of the pipeline notebooks, only `cf_04_validate` reads it.

## Notebooks

All six live in [`pipelines/insurance/notebooks/`](pipelines/insurance/notebooks/). Language and cluster
come from `ins_claims.yeedu`. Table names are as the code writes them: Hive metastore `database.table`,
with no catalog prefix.

| # | Notebook | Language | Cluster | What it does |
|---|---|---|---|---|
| 1 | [`cf_01_bronze`](pipelines/insurance/notebooks/cf_01_bronze.ipynb) | Python3 | `onprem-s` | Copies every Postgres table, unchanged, into `bronze_cf` and `audit_cf`; reconciles row counts |
| 2 | [`cf_02_silver`](pipelines/insurance/notebooks/cf_02_silver.ipynb) | Python3 | `onprem-s` | Types, normalises and de-duplicates the raw systems into one claims model in `silver_cf` |
| 3 | [`cf_03_gold`](pipelines/insurance/notebooks/cf_03_gold.ipynb) | Python3 | `onprem-s` | Builds the identity network, finds rings, scores every claim, writes the SIU tables to `gold_cf` |
| 4 | [`cf_04_validate`](pipelines/insurance/notebooks/cf_04_validate.ipynb) | Python3 | `onprem-s` | Re-checks bronze, silver and gold against the answer key; fails the run on any mismatch |
| 5 | [`cf_05_dashboard`](pipelines/insurance/notebooks/cf_05_dashboard.ipynb) | Python3 | `onprem-s` | Charts the SIU review pack from `gold_cf` |
| - | [`cf_explore`](pipelines/insurance/notebooks/cf_explore.ipynb) | Python3 | `onprem-s` | Ad hoc: shows why three alarms raised by the old rules are not fraud |

### cf_01_bronze

- **Reads:** Postgres `cf_claims_dirty`: every base table outside `pg_catalog` and `information_schema`,
  found through `information_schema.tables`, plus `_catalog.tables` for table descriptions.
- **Writes:** `bronze_cf.<schema>_<table>` for each of the 16 source tables (for example
  `fnol_callcentre.calls` becomes `bronze_cf.fnol_callcentre_calls`), `bronze_cf.catalog_tables`, and
  `audit_cf.<table>` for the six `_ground_truth` tables.
- Full reload as Parquet. Every column stays `STRING`. Keeps the source audit columns `_row_id`,
  `_batch_id` and `_loaded_at`; adds `_ingested_at` and `_source`; sets the table comment and lineage
  table properties.
- Drops any table in `bronze_cf` or `audit_cf` that no longer matches a source table.
- Compares every table's row count with Postgres and fails on any mismatch. Expected total: 305,093 rows
  across the 16 source tables.

### cf_02_silver

- **Reads:** `bronze_cf.policy_admin_customers`, `bronze_cf.policy_admin_policies`,
  `bronze_cf.policy_admin_vehicles`, `bronze_cf.fnol_app_reports`, `bronze_cf.fnol_callcentre_calls`,
  `bronze_cf.claims_claims`, `bronze_cf.party_registry_parties`, `bronze_cf.garage_portal_garages`,
  `bronze_cf.garage_portal_invoices`, `bronze_cf.garage_portal_invoice_lines`,
  `bronze_cf.payments_payments`, `bronze_cf.reference_parts`, `bronze_cf.reference_part_aliases`,
  `bronze_cf.reference_loss_type_aliases`.
- **Writes:** `silver_cf.ref_part`, `silver_cf.dim_garage`, `silver_cf.dim_customer`,
  `silver_cf.dim_policy`, `silver_cf.fnol`, `silver_cf.claims`, `silver_cf.claim_parties`,
  `silver_cf.invoice_lines`, `silver_cf.invoices`, `silver_cf.payments`, `silver_cf.dq_exceptions`.
- Normalises phone numbers to 10 digits and names to a name key (longest part plus sorted initials, so
  `R. Sharma` and `SHARMA RAHUL` both become `SHARMA|RS`). Parses dates in four formats, rupee amounts
  written as text, bank accounts, vehicle registrations and free-text part names.
- Matches policy references, which arrive in six formats, on their 6-digit serial. Maps call-centre loss
  descriptions to loss codes. Corrects a call-centre incident date typed a year early when the next year
  fits the policy.
- Merges app and call-centre reports into `fnol`. Every report after the first for the same incident gets
  `duplicate_of`, naming the first.
- Resolves claim parties to a `person_id` with connected components: two rows are the same person when
  they share name key and date of birth, or name key and mobile.
- Computes each invoice's parts ratio (billed ÷ price list) and recovers a payment's missing claim number
  from its remarks.
- Logs every defect found and fixed in `silver_cf.dq_exceptions`, one row per source row and column.

### cf_03_gold

- **Reads:** the `silver_cf` tables above, and `bronze_cf.reference_pin_areas` for district names.
- **Writes:** `gold_cf.policy_identifiers`, `gold_cf.policy_network`, `gold_cf.ring_links`,
  `gold_cf.rings`, `gold_cf.garage_stats`, `gold_cf.mule_accounts`, `gold_cf.double_payments`,
  `gold_cf.claim_scores`, `gold_cf.siu_referrals`, `gold_cf.siu_entities`, `gold_cf.legacy_flags`,
  `gold_cf.claims_by_week`, `gold_cf.dq_scorecard`, `gold_cf.kpi_summary`.
- Links two policies when they share a personal identifier: a mobile, an e-mail, a bank account
  (registered or paid into), or a passenger or witness. Landlines, home addresses and garage numbers do
  not count. A connected group held by three or more policyholders is a ring.
- Flags a garage whose median parts ratio is 1.4× or more over 30+ invoices, an account paid under 3+
  different names, and an incident paid on more than one claim.
- Scores every claim with fixed points: in a ring 50, incident already paid 50, paid to a mule account 40,
  passenger or witness seen on another policy 30, invoice parts at 1.5× the price list 20, outlier garage
  10, incident within 30 days of cover starting 10. A score of 30 or more is referred; `reasons` lists
  what scored.
- `legacy_flags` reproduces the old rules engine's five rules (incident within 90 days, 3+ claims on a
  policy, area spike week, estimate of ₹2 lakh or more, shared phone or address) for comparison.

### cf_04_validate

- **Reads:** `bronze_cf`, `silver_cf`, `gold_cf` and `audit_cf`. Writes nothing.
- Bronze: 17 tables in `bronze_cf` and the 6 answer-key tables in `audit_cf`; 305,093 source rows; every
  column still `STRING`.
- Silver: every first notice matched a policy, loss type and date; the 1,200 duplicate reports are
  exactly the planted ones; claim policies and incident dates match the answer key (46 year typos
  corrected); party rows resolve to exactly the real people; only the 40 premium refunds have no claim;
  parts ratios match; `silver_cf.dq_exceptions` equals `audit_cf.issue_log` row for row.
- Gold: exactly the 3 planted rings and the 1 planted garage; each of the seven indicators and every
  claim's score match the answer key; every planted fraud claim is referred; none of the hailstorm,
  fleet or household decoy claims is referred, although the old rules flag all of them; each legacy rule
  matches; `kpi_summary` shows 12,688 reports, 1,200 duplicates, 11,500 claims, 5,063 legacy flags and
  203 referrals.
- Ends with an `assert`, so the run fails if any check fails.

### cf_05_dashboard

- **Reads:** `gold_cf.kpi_summary`, `gold_cf.ring_links`, `gold_cf.rings`, `gold_cf.garage_stats`,
  `gold_cf.claim_scores`, `gold_cf.claims_by_week`, `gold_cf.double_payments`, `gold_cf.siu_referrals`,
  `gold_cf.siu_entities`, `gold_cf.legacy_flags`, `gold_cf.dq_scorecard`. Writes nothing.
- Eight sections, each a question from someone at the insurer: headline tiles; old-rule flags against
  referrals and the SIU's capacity of about 200 cases; a network chart per ring; garage pricing; the
  hailstorm week; incidents paid twice; the referral list; data defects by type.

### cf_explore

- **Reads:** `gold_cf.claims_by_week`, `gold_cf.policy_network`, `gold_cf.claim_scores`,
  `gold_cf.policy_identifiers`, `gold_cf.legacy_flags`, `silver_cf.claims`, `silver_cf.dim_policy`,
  `silver_cf.dim_customer`, `silver_cf.claim_parties`, `silver_cf.payments`,
  `bronze_cf.policy_admin_vehicles`. Writes nothing.
- Three alarms the old rules raise that are not fraud: a hailstorm week (600+ claims in one PIN area in
  the week of 8 April 2024), a fleet policy with 38 claims, and a father and son who share a phone,
  landline and address.

## Jobs

`ins_claims.yeedu` carries no job configs.

## Running it

**Cluster:** `onprem-s` for every notebook. The notebook configs in `ins_claims.yeedu` set no Spark conf,
packages, jars or resources. The notebooks set their own session options: silver, gold and validate use
8 shuffle partitions and an `Asia/Kolkata` session time zone.

**Environment variables:**

| Variable | Read by | What it is for | Default |
|---|---|---|---|
| `CF_PG_URL` | cf_01 | JDBC URL of the Postgres source. The database name is taken from its last path segment | none, required |
| `CF_PG_USER` | cf_01 | Postgres user | `cf_reader` |
| `CF_PG_READER_PASSWORD` | cf_01 | Password for that user | none, required |
| `CF_WAREHOUSE` | cf_01, cf_02, cf_03 | Base path for each layer's `CREATE DATABASE ... LOCATION '<path>/<db>.db'` | `s3a://warehouse` |
| `CF_PYLIBS` | cf_05 | Folder the dashboard installs its Python libraries into | `/scratch/disk1/cf-pylibs` |

The bronze notebook's markdown says `CF_PG_URL` and `CF_PG_READER_PASSWORD` come from workspace secrets.
No credentials are stored in this folder.

**Packages:**

- cf_01 reads Postgres through Spark's JDBC source with `org.postgresql.Driver`. The `.yeedu` lists no
  packages for any notebook, so the driver has to be on the cluster already. How `onprem-s` provides it
  is unclear from the export.
- Every notebook uses `enableHiveSupport()`, so the cluster needs a Hive metastore and write access to
  `CF_WAREHOUSE`.
- cf_05 installs `matplotlib<3.10`, `pandas<2.3`, `numpy<2` and `pyarrow<18` with
  `pip install --target $CF_PYLIBS` when matplotlib is not already in that folder, then puts the folder
  first on `sys.path`.

**Run order:** cf_01 → cf_02 → cf_03 → cf_04 → cf_05. cf_explore any time after cf_03. Every table is
written with overwrite, so re-running from cf_01 rebuilds all layers.

## Where the data comes from

The source is the Postgres database `cf_claims_dirty`, read through the read-only role `cf_reader`.
cf_01 copies whatever base tables exist. The code reads 15 of the 16 source tables by name downstream:

| Source system | Bronze tables |
|---|---|
| Policy admin | `policy_admin_customers`, `policy_admin_policies`, `policy_admin_vehicles` |
| FNOL, app | `fnol_app_reports` |
| FNOL, call centre | `fnol_callcentre_calls` |
| Claims register | `claims_claims` |
| Claim-party registry | `party_registry_parties` |
| Garage portal | `garage_portal_garages`, `garage_portal_invoices`, `garage_portal_invoice_lines` |
| Payments | `payments_payments` |
| Reference data | `reference_parts`, `reference_part_aliases`, `reference_loss_type_aliases`, `reference_pin_areas` |

Two more schemas sit alongside the source systems:

- `_catalog.tables`: the source's own description and grain for each table.
- `_ground_truth`: the answer key, copied to `audit_cf.claims`, `audit_cf.garages`, `audit_cf.incidents`,
  `audit_cf.issue_log`, `audit_cf.parties` and `audit_cf.rings`. It records every planted defect, the
  planted fraud and decoy claims, and the expected indicators and score for every claim.

The data is synthetic: the insurer is described as fictional, and the defects and fraud cases are planted
and listed in `_ground_truth`. **The generator that creates and loads `cf_claims_dirty` is not in this
repo.** Nothing under `notebooks/data-generators/`, `pipelines/`, `automation/` or `workspaces/` writes to
it, and who created the database is unclear from the code.

## Notes

- cf_04's checks are pinned to this exact dataset: it hard-codes 305,093 source rows, 17 bronze tables,
  3 rings, 12 double payments, 203 referrals and the other KPI figures. Against any other version of the
  source it fails. cf_01's row-count check compares with Postgres live, so it does not depend on the
  totals.
- cf_explore hard-codes the cases it examines: PIN area `422`, week `2024-04-08`, one fleet policy number
  and two customer IDs.
- cf_05 needs `CF_PYLIBS` to be a writable path on the cluster, and pip must be able to download the
  four libraries on the first run.
- The dashboard's titles say "claims to 30 June 2025" as fixed text; they do not read the date from the
  data.

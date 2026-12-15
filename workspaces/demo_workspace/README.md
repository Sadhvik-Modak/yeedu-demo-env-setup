# demo_workspace

`demo_workspace` (workspace 298 on demo.yeedu.io) is the mixed demo workspace.
It holds a little of everything Yeedu runs. That includes the industry
business-metric notebooks from this repo, NYC taxi SQL queries, Turbo benchmark
queries, a lakehouse SQL walkthrough over S3 external tables, a PySpark
connectors catalog, four pandas/scikit-learn ML notebooks, a Scala Spark ML
notebook and a tour of IPython magic commands. The workspace has 111 notebooks.
This folder has the 25 that are enabled.

```
demo_workspace/
  demo_workspace.yeedu       25 notebook configs (cluster, language, Spark conf); no jobs
  yeedu-demo-env-setup/      the workspace's git clone of this repo: 13 notebooks
  notebooks/                 9 standalone notebooks
  demo_notebook_scripts/     the magic-commands tour
  *.ipynb                    2 ML notebooks at the workspace root
```

The export has no data files. See [Where the data comes from](#where-the-data-comes-from).

## Notebooks

Language and cluster come from `demo_workspace.yeedu`. If the notebook's name in
Yeedu differs from its file name, the Yeedu name is given in brackets.

### Industry business-metric tables (from this repo)

These 13 notebooks are under `yeedu-demo-env-setup/` because in the workspace
they live in a git clone of this repo. At export time their cells matched the
top-level copies under [`notebooks/`](../../notebooks/README.md) exactly.

Each DataFrame notebook and its `_sql` twin write the same table. The `_sql`
version uses `%%sql` cells (`DROP TABLE IF EXISTS`, then `CREATE TABLE ... AS`).
All 12 are registered as Python3 notebooks.

| Vertical | Workspace notebooks | Top-level copies | Cluster | Reads | Writes |
|---|---|---|---|---|---|
| Life sciences | [DataFrame](yeedu-demo-env-setup/notebooks/data-transformation/trial_pipeline_health_summary.ipynb) · [SQL](yeedu-demo-env-setup/notebooks/data-transformation/trial_pipeline_health_summary_sql.ipynb) | [DataFrame](../../notebooks/data-transformation/trial_pipeline_health_summary.ipynb) · [SQL](../../notebooks/data-transformation/trial_pipeline_health_summary_sql.ipynb) | `onprem-s` | `clinical_trials.trial_registry` | `clinical_trials.trial_pipeline_health_summary_v1` |
| Healthcare | [DataFrame](yeedu-demo-env-setup/notebooks/data-transformation/readmission_risk_summary.ipynb) · [SQL](yeedu-demo-env-setup/notebooks/data-transformation/readmission_risk_summary_sql.ipynb) | [DataFrame](../../notebooks/data-transformation/readmission_risk_summary.ipynb) · [SQL](../../notebooks/data-transformation/readmission_risk_summary_sql.ipynb) | `onprem-l` (DataFrame), `onprem-s` (SQL) | `medicare_claims.inpatient_claims` | `medicare_claims.readmission_risk_summary_v1` |
| Pharma | [DataFrame](yeedu-demo-env-setup/notebooks/data-transformation/drug_safety_signal_summary.ipynb) · [SQL](yeedu-demo-env-setup/notebooks/data-transformation/drug_safety_signal_summary_sql.ipynb) | [DataFrame](../../notebooks/data-transformation/drug_safety_signal_summary.ipynb) · [SQL](../../notebooks/data-transformation/drug_safety_signal_summary_sql.ipynb) | `onprem-s` | `pharmacovigilance.adverse_events` | `pharmacovigilance.drug_safety_signal_summary_v1` |
| Agriculture | [DataFrame](yeedu-demo-env-setup/notebooks/data-transformation/crop_yield_trend_summary.ipynb) · [SQL](yeedu-demo-env-setup/notebooks/data-transformation/crop_yield_trend_summary_sql.ipynb) | [DataFrame](../../notebooks/data-transformation/crop_yield_trend_summary.ipynb) · [SQL](../../notebooks/data-transformation/crop_yield_trend_summary_sql.ipynb) | `onprem-s` | `agriculture.crop_statistics` | `agriculture.crop_yield_trend_summary_v1` |
| Financial services | [DataFrame](yeedu-demo-env-setup/notebooks/data-transformation/fraud_risk_summary.ipynb) · [SQL](yeedu-demo-env-setup/notebooks/data-transformation/fraud_risk_summary_sql.ipynb) | [DataFrame](../../notebooks/data-transformation/fraud_risk_summary.ipynb) · [SQL](../../notebooks/data-transformation/fraud_risk_summary_sql.ipynb) | `onprem-s` | `payments.card_transactions` | `payments.fraud_risk_summary_v1` |
| Digital marketing | [DataFrame](yeedu-demo-env-setup/notebooks/data-transformation/customer_rfm_segmentation.ipynb) · [SQL](yeedu-demo-env-setup/notebooks/data-transformation/customer_rfm_segmentation_sql.ipynb) | [DataFrame](../../notebooks/data-transformation/customer_rfm_segmentation.ipynb) · [SQL](../../notebooks/data-transformation/customer_rfm_segmentation_sql.ipynb) | `onprem-s` | `retail.orders` | `retail.customer_rfm_segments_v1` |

What each one computes:

- **Trial pipeline health.** Groups trials by `phase` and computes the trial
  count, average enrollment, the completed, terminated and actively recruiting
  counts, and the termination rate.
- **Readmission risk.** For each beneficiary, `LAG` over admission date gives
  the gap since the previous discharge. A gap of 30 days or less counts as a
  readmission. Results are aggregated by primary ICD-9 diagnosis code: total
  admissions, readmissions within 30 days, average claim payment and
  readmission rate.
- **Drug safety signals.** Groups by drug name and reaction term and computes
  the report count, serious count, death count and serious rate.
- **Crop yield trend.** Cleans the formatting and suppression markers in the
  NASS values, then pivots them into area harvested, production and yield per
  acre for each state, commodity and census year. Adds the yield change from
  the 2012 census to the 2017 census.
- **Fraud risk.** Groups transactions by amount bucket (`0-10` to `500+`) and
  hour of day, and computes the transaction count, fraud count, flagged amount
  and fraud rate.
- **Customer RFM segmentation.** Computes recency, frequency and monetary value
  per customer and scores each one in quintiles. The summed score maps to a
  segment: Champions, Loyal Customers, Potential Loyalists, At Risk or Lost.

The dashboard reads the tables above:

- **[`portfolio_summary_dashboard.ipynb`](yeedu-demo-env-setup/notebooks/visualization/portfolio_summary_dashboard.ipynb)**
  [`portfolio_summary_dashboard_visualizations`]: Python3, `onprem-s`, Spark
  conf `spark.yeedu.turbo.debug=false`. Top-level copy:
  [`notebooks/visualization/portfolio_summary_dashboard.ipynb`](../../notebooks/visualization/portfolio_summary_dashboard.ipynb).
  It pip-installs pandas, matplotlib and seaborn, then reads seven `_v1` tables
  and draws one Matplotlib/Seaborn chart per vertical:
  - trials by phase
  - top 15 diagnoses by admissions
  - top 15 drug/reaction signals
  - biggest crop-yield movers
  - fraud rate by amount bucket
  - RFM segment pie
  - revenue by sales channel

  It writes nothing.

### NYC taxi SQL and Turbo benchmarks

- **[`notebooks/NYC_Taxi_Analytics.ipynb`](notebooks/NYC_Taxi_Analytics.ipynb)**:
  SQL, `onprem-s`. Runs nine queries over `nyc_taxi.yellow_tripdata`:
  - daily revenue and trip count
  - revenue by payment type
  - top 20 pickup locations by revenue
  - trips by pickup hour
  - average distance by passenger count
  - top 20 tips
  - average fare by hour
  - trips over 20 miles

  It shows result grids and writes nothing. This is a separate workspace
  notebook, not part of the clone, but its cells are the same as
  [`notebooks/data-transformation/nyc_taxi_analytics.ipynb`](../../notebooks/data-transformation/nyc_taxi_analytics.ipynb).
- **[`notebooks/taxi_data_benchmark.ipynb`](notebooks/taxi_data_benchmark.ipynb)**:
  SQL, `large_turbo_catalog_cluster`, Spark conf
  `spark.yeedu.turbo.progressbar.enabled=false` and `spark.yeedu.turbo.debug=false`.
  Runs four queries labelled Simple, Medium, Selective and Ridiculous against
  `bronze.benchmarking.nyc_taxi_data`, a three-part catalog.schema.table name:
  - Simple: the latest 1,000 trips.
  - Medium: the lowest total amount per pickup year and month, using `ROW_NUMBER`.
  - Selective: a narrow filter on coordinates, vendor, dates, payment type and amount.
  - Ridiculous: a count over a `GROUP BY` on all 23 columns.

  It writes nothing.
- **[`notebooks/taxi_data_benchmark_clone.ipynb`](notebooks/taxi_data_benchmark_clone.ipynb)**:
  SQL, `large_turbo_catalog_cluster`. Same four queries. See [Notes](#notes).

### Lakehouse SQL

- **[`notebooks/lakehouse_sql_analytics.ipynb`](notebooks/lakehouse_sql_analytics.ipynb)**:
  SQL, `s_aws_yeedu_unity`. Switches to `qa_demo.sales_data` and creates three
  external tables if they don't exist, all under
  `s3://yeedu-bucket/test/worldsCustomerDataAllFormats/`:
  - `customers_ext`: Delta
  - `products_ext`: CSV with a declared schema
  - `orders_ext`: Parquet

  It then runs these queries:
  - monthly signup cohorts and retention
  - churn labels (no order in the 90 days before 2025-05-01)
  - historical customer lifetime value
  - product-pair frequency
  - RFM features
  - ad hoc joins: sales by country and category, orders with no matching
    customer, running quantity per customer, monthly revenue, a 5% product sample

  The only writes are the three external table definitions.

### Platform features

- **[`notebooks/00_pyspark_connectors_catalog.ipynb`](notebooks/00_pyspark_connectors_catalog.ipynb)**:
  Python3, `onprem-s`. Sections 1 to 24 are templates, one cell per external
  system:
  - object storage: S3/Ceph/MinIO, ADLS Gen2, GCS, HDFS
  - databases: PostgreSQL, MySQL/MariaDB, Oracle, SQL Server, and JDBC write-back
  - streaming: Kafka (stream and batch), Azure Event Hubs
  - NoSQL and search: MongoDB, Cassandra, Elasticsearch/OpenSearch, Redis
  - warehouses: Snowflake, BigQuery, Redshift
  - table formats: Delta, Iceberg, Hudi
  - files and APIs: Avro/ORC/XML/CSV/JSON, a REST API pattern

  Each template builds a reader with placeholder hosts and credentials and
  leaves `.load()` commented out, so the notebook runs with no network and no
  credentials. Section 25 runs for real. It lists the cluster's Hive metastore
  databases and counts rows in up to 16 tables. The last code cell prints all
  23 Maven coordinates as one `spark.jars.packages` value. The closing markdown
  lists Databricks features with no open-source equivalent and what Yeedu could
  build to close the gap.
- **[`notebooks/ai_code.ipynb`](notebooks/ai_code.ipynb)** [`ai_code_generator`]:
  Python3, `onprem-l`. One cell that counts the rows in `bronze_retail.customer`.
  As exported it fails. See [Notes](#notes).
- **[`demo_notebook_scripts/magic_commands_notebook_sample.ipynb`](demo_notebook_scripts/magic_commands_notebook_sample.ipynb)**
  [`magic_commands_notebook`]: Python3, `s_azure_yeedu`. Demonstrates one
  IPython magic per cell: `%%time`, `%%bash`, `%lsmagic`, `%cd`, `%env`,
  `%set_env`, `%mkdir`, `%ls`, `%pwd`, `%%html`, `%%perl`, `%%writefile`,
  `%cat`, `%dhist`, `%pushd`/`%dirs`. It has no data inputs. It creates
  `magic_dir/` and `my_script.py` in the kernel's working directory.

### Machine learning (pandas and scikit-learn)

All four read a CSV from `/files/demo_notebook_scripts/` and run on the driver
with pandas. None of them uses Spark.

- **[`customer-churn-analysis.ipynb`](customer-churn-analysis.ipynb)**
  [`customer_churn_analysis`]: Python3, `s_aws_yeedu_unity`. Reads
  `bigml_59c28831336c6604c800002a.csv`, a table of telecom customers with
  `state`, `area code`, `international plan`, `voice mail plan` and `churn`
  columns. It plots churn against each of these, then label-encodes and scales
  the features. It compares Gradient Boosting, SVM, Random Forest, KNN and
  Logistic Regression with 10-fold stratified cross-validation and shows
  accuracy, confusion-matrix heatmaps, classification reports and Gradient
  Boosting feature importances.
- **[`notebooks/breast_cancer_analysis.ipynb`](notebooks/breast_cancer_analysis.ipynb)**:
  Python3, `onprem-l`. Reads `Breast_cancer_data.csv`, which has a binary
  `diagnosis` column. It draws a scatter matrix and scales the features with
  hand-written standard and min-max scalers. It fits Logistic Regression and
  Random Forest on scaled and raw features, cross-validates them, and builds a
  StandardScaler + Logistic Regression pipeline. It saves the Random Forest with
  joblib to a local file named `breast cancer MLP`.
- **[`natural-language-processing-nlp-for-beginners.ipynb`](natural-language-processing-nlp-for-beginners.ipynb)**
  [`nlp_notebook`]: Python3, `onprem-l`. Starts with `CountVectorizer` on three
  toy sentences, then reads `spam.csv`, SMS messages labelled ham or spam. It
  plots message lengths, removes stopwords with NLTK and counts the top words
  per class. It trains Multinomial Naive Bayes on a bag of words and reports
  accuracy, a confusion matrix and ROC AUC, then repeats with a CountVectorizer
  + TF-IDF + Naive Bayes pipeline. The last cells show `CountVectorizer` options
  without fitting them.
- **[`notebooks/weather-classification.ipynb`](notebooks/weather-classification.ipynb)**:
  Python3, `onprem-s`. Reads `weather data classification.csv` and cleans it:
  - wind speed units
  - precipitation strings
  - misspelt cloud cover and season values
  - a combined `{Temperature},{Humdity}` column, split in two
  - out-of-range values, set to NaN

  It plots the distributions by weather type, then preprocesses with a
  `ColumnTransformer` (KNN imputation and scaling, ordinal encoding, one-hot
  encoding). It compares KNN, SVM, Decision Tree, XGBoost and Random Forest
  with 5-fold cross-validation.

### Scala

- **[`notebooks/retail_sales_analysis.ipynb`](notebooks/retail_sales_analysis.ipynb)**:
  Scala, `s_aws_yeedu_unity`. A Spark ML linear regression of `sales` on
  `day_number`, run twice:
  - On a 10-row in-memory dataset, predicting days 11 to 15.
  - On `/files/demo_notebook_scripts/retail_sales.csv`, which needs `day_number`,
    `date` and `sales` columns. This run adds basic stats, standard scaling, a
    train/test split, RMSE and R², residuals, and predictions for days 501 to 510.

  It writes nothing.

## Running them

### Clusters

`demo_workspace.yeedu` names each notebook's cluster but does not define it. To
recreate this workspace elsewhere, you need clusters with these names, or you
need to point the notebooks at other clusters.

| Cluster | Notebooks |
|---|---|
| `onprem-s` | 15: the connectors catalog, `NYC_Taxi_Analytics`, `weather-classification`, the dashboard, and 11 of the 12 transforms |
| `onprem-l` | `ai_code`, `breast_cancer_analysis`, the NLP notebook, `readmission_risk_summary` |
| `s_aws_yeedu_unity` | `customer-churn-analysis`, `lakehouse_sql_analytics`, `retail_sales_analysis` |
| `s_azure_yeedu` | `magic_commands_notebook_sample` |
| `large_turbo_catalog_cluster` | `taxi_data_benchmark`, `taxi_data_benchmark_clone` |

Only three notebooks set Spark conf in the `.yeedu` file:
- The dashboard sets `spark.yeedu.turbo.debug`.
- The two benchmarks set `spark.yeedu.turbo.progressbar.enabled` and
  `spark.yeedu.turbo.debug`.

No notebook sets packages, jars, files or executor/driver sizing there.

### Environment variables, widgets and secrets

None of the 25 notebooks reads an environment variable, a widget or a secret.

- `breast_cancer_analysis.ipynb` has a text widget named `param_1` in its
  metadata, but no cell uses it.
- `magic_commands_notebook_sample.ipynb` sets `HADOOP_HOME`, `HIVE_HOME` and
  `JAVA_HOME` with `%set_env`. This is a demonstration; the notebook does not
  depend on them.
- The credential-like strings in the connectors catalog are placeholders such
  as `<PG_PASSWORD>`.

### Packages and external services

- **PyPI at run time.** These notebooks start with a `pip install`, so the
  cluster needs access to PyPI:

  | Notebook | Packages |
  |---|---|
  | Dashboard | pandas, matplotlib, seaborn |
  | `breast_cancer_analysis` | numpy, pandas, matplotlib, scikit-learn |
  | `customer-churn-analysis` | scikit-learn, pandas, numpy, matplotlib, seaborn, xgboost |
  | NLP notebook | pandas, numpy, matplotlib, seaborn, scikit-learn, nltk |
  | `weather-classification` | numpy, pandas, matplotlib, seaborn, scikit-learn, xgboost |

  The NLP notebook also runs `nltk.download('stopwords')`, which needs
  internet access.
- **`%%sql` in the `_sql` transforms.** Their markdown says to install
  `sparksql-magic` only on a platform that doesn't provide `%%sql` natively.
- **Connectors catalog.** It runs as-is with no extra packages. To make one cell
  real, fill in its host and credentials and add its Maven coordinates to the
  cluster's `spark.jars.packages`. The notebook explains why the cluster is the
  right place: `spark.jars.packages` set in a cell only applies to the first
  Spark session.
- **`lakehouse_sql_analytics`** needs a `qa_demo` catalog with a `sales_data`
  schema, plus read access to the S3 bucket above.
- **The benchmarks** need a `bronze` catalog containing
  `benchmarking.nyc_taxi_data`.
- **The magic-commands tour** needs bash and perl on the kernel host for
  `%%bash` and `%%perl`.

### Run order

1. **Industry tables.** Run the vertical's generator from the top-level
   [`notebooks/data-generators/`](../../notebooks/data-generators/) (see the
   next section), then either the DataFrame or the `_sql` transform. Both write
   the same table, so one of them is enough.
2. **Dashboard.** Run it last, after all seven `_v1` tables exist. The seventh,
   `commerce.channel_revenue_summary_v1`, comes from
   [`notebooks/data-transformation/channel_revenue_summary.ipynb`](../../notebooks/data-transformation/channel_revenue_summary.ipynb),
   which is not one of this workspace's enabled notebooks. A cell fails if its
   table is missing.
3. **`NYC_Taxi_Analytics`.** Run it after
   [`nyc_taxi_ingest.ipynb`](../../notebooks/data-generators/nyc_taxi_ingest.ipynb).
4. **`ai_code`.** Run it after the medallion bronze step, and after the fix in
   [Notes](#notes).
5. **Everything else** is independent. Run each notebook top to bottom.

## Where the data comes from

| Notebooks | Input | Created by | In this repo? |
|---|---|---|---|
| `trial_pipeline_health_summary` (+ `_sql`) | `clinical_trials.trial_registry` | [`clinical_trials_registry_ingest.ipynb`](../../notebooks/data-generators/clinical_trials_registry_ingest.ipynb) (ClinicalTrials.gov API v2) | Yes |
| `readmission_risk_summary` (+ `_sql`) | `medicare_claims.inpatient_claims` | [`medicare_inpatient_claims_ingest.ipynb`](../../notebooks/data-generators/medicare_inpatient_claims_ingest.ipynb) (CMS DE-SynPUF sample) | Yes. [`medicare_beneficiary_ingest.ipynb`](../../notebooks/data-generators/medicare_beneficiary_ingest.ipynb) writes `medicare_claims.beneficiary_summary`, which neither readmission notebook reads. |
| `drug_safety_signal_summary` (+ `_sql`) | `pharmacovigilance.adverse_events` | [`fda_adverse_event_ingest.ipynb`](../../notebooks/data-generators/fda_adverse_event_ingest.ipynb) (openFDA API) | Yes |
| `crop_yield_trend_summary` (+ `_sql`) | `agriculture.crop_statistics` | [`usda_crop_statistics_ingest.ipynb`](../../notebooks/data-generators/usda_crop_statistics_ingest.ipynb) (USDA NASS census, 2012 and 2017) | Yes |
| `fraud_risk_summary` (+ `_sql`) | `payments.card_transactions` | [`card_transactions_ingest.ipynb`](../../notebooks/data-generators/card_transactions_ingest.ipynb) (Worldline/ULB card fraud dataset via OpenML) | Yes |
| `customer_rfm_segmentation` (+ `_sql`) | `retail.orders` | [`retail_order_ingest.ipynb`](../../notebooks/data-generators/retail_order_ingest.ipynb) (UCI Online Retail II) | Yes |
| `portfolio_summary_dashboard` | The six `_v1` tables above, plus `commerce.channel_revenue_summary_v1` | The six transforms above, plus [`channel_revenue_summary.ipynb`](../../notebooks/data-transformation/channel_revenue_summary.ipynb), which reads the `commerce.*` tables from [`tpcds_retail_ingest.ipynb`](../../notebooks/data-generators/tpcds_retail_ingest.ipynb) | Yes. None of the generators, and not `channel_revenue_summary`, are among this workspace's enabled notebooks. |
| `NYC_Taxi_Analytics` | `nyc_taxi.yellow_tripdata` | [`nyc_taxi_ingest.ipynb`](../../notebooks/data-generators/nyc_taxi_ingest.ipynb) (NYC TLC yellow-taxi Parquet for January 2026) | Yes, but not enabled in this workspace |
| `ai_code` | `bronze_retail.customer` | Medallion step 0, [`00_bronze_generate_and_land.ipynb`](../../notebooks/medallion/nb/00_bronze_generate_and_land.ipynb) (TPC-DS via DuckDB `dsdgen`). Also exported in [`../medallion_tpcds/`](../medallion_tpcds/). | Yes. The [medallion README](../../notebooks/medallion/README.md) records step 0 running on `onprem-l`, the same cluster `ai_code` uses. |
| `taxi_data_benchmark`, `taxi_data_benchmark_clone` | `bronze.benchmarking.nyc_taxi_data` | Nothing in this repo. Where it was loaded from is unclear from the code. Its columns (`tpepPickupDateTime`, `puYear`, `startLon`, ...) are not the schema of `nyc_taxi.yellow_tripdata`. | No |
| `lakehouse_sql_analytics` | Delta, CSV and Parquet files under `s3://yeedu-bucket/test/worldsCustomerDataAllFormats/` | Nothing in this repo | No |
| `customer-churn-analysis`, `breast_cancer_analysis`, NLP notebook, `weather-classification`, `retail_sales_analysis` | CSVs in `/files/demo_notebook_scripts/` | Files uploaded to the `/demo_notebook_scripts/` folder of workspace 298 on demo.yeedu.io (all five confirmed there on 2026-12-15). They are not in this export or anywhere in this repo. | No |
| `retail_sales_analysis` (first half) | A 10-row dataset built in the notebook | The notebook itself | n/a |
| `00_pyspark_connectors_catalog` | Placeholders only. Section 25 reads whatever the cluster's Hive metastore holds. | n/a | n/a |
| `magic_commands_notebook_sample` | None | n/a | n/a |

## Notes

- **Two copies of the 13 clone notebooks.** At export time, the notebooks under
  `yeedu-demo-env-setup/` had the same cells as their top-level copies. The
  workspace runs its own clone, so a change pushed to the top-level copy reaches
  the workspace only when that clone is synced.
- **`NYC_Taxi_Analytics` has a duplicate query.** Cells 4 and 5 run the same
  "trip volume by pickup hour" query. The top-level `nyc_taxi_analytics.ipynb`
  has the same duplicate.
- **`taxi_data_benchmark_clone` is a near-copy.** Its SQL is identical to
  `taxi_data_benchmark`. The two differ only in their `.yeedu` entries:
  - The clone writes the debug setting as `spark.yeedu.turbo.debug= false`,
    with a space after `=`.
  - The clone's `should_append_params` is `false`; the original's is `true`.

  Both conf lists also have a leading space before `spark.yeedu.turbo.debug`.
  Which copy is meant to be kept is unclear.
- **`ai_code.ipynb` fails as exported.** A bare `bronze_retail.customer` line
  before `spark.table(...)` raises `NameError`. With that line removed, the
  cell is a plain row count.
- **`breast_cancer_analysis.ipynb` fails partway.** It never imports
  `RandomForestClassifier`, so the first Random Forest cell raises `NameError`,
  and so does every later cell that uses it. Other leftovers:
  - an empty first markdown cell
  - a Kaggle cell that walks `/kaggle/input`
  - the unused widget `param_1`
  - a saved model file named `breast cancer MLP` that actually holds a Random Forest
- **`retail_sales_analysis.ipynb` has garbled comments.** The comments in the
  last cell contain broken characters from an emoji encoding problem. The code
  is not affected.
- **`lakehouse_sql_analytics.ipynb` hard-codes its environment:** the bucket
  path `s3://yeedu-bucket/test/...`, the `qa_demo` catalog, and the reference
  date `2025-05-01` used for churn and recency.
- **The connectors catalog uses fake hostnames by design.** Endpoints, account
  names and buckets are placeholders such as `s3.example.internal`,
  `examplelake` and `gs://example-landing/`. Its intro frames the catalog as a
  sovereign-cloud provider's Databricks migration question. This copy differs
  from the one on demo.yeedu.io only in that wording and those placeholder
  names.
- **Magic-commands tour:**
  - `%env` with no arguments prints the kernel's whole environment. Check what
    it shows before running it in front of an audience.
  - The `%cd` cells leave the working directory at `/etc`, so the later
    `%mkdir magic_dir` needs write access there.
  - `%mkdir magic_dir` runs twice, and the second call fails if the first one
    succeeded.
  - `%pushd /magic_dir` uses an absolute path that the notebook never creates.
- **Language vs. kernelspec.** The Language values come from the `.yeedu` file.
  The `.ipynb` files of the four SQL notebooks have a Python 3 kernelspec.
- **Cluster split for readmission.** `readmission_risk_summary` runs on
  `onprem-l`, while its `_sql` twin and the other transforms run on `onprem-s`.
  The code doesn't say why.

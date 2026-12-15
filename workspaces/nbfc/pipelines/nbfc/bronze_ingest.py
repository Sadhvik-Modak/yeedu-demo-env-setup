"""Bronze: copy the raw NBFC Postgres source into the Hive metastore, unchanged.

Every base table of the source database lands as a Parquet table:

    <schema>.<table>          -> bronze_nbfc.<schema>__<table>
    _catalog.tables           -> bronze_nbfc.catalog__tables
    _ground_truth.<table>     -> audit_nbfc.<table>   (answer key, validation only)

Columns stay STRING exactly as the source has them; the source audit columns
(_row_id, _batch_id, _loaded_at) are kept and two ingestion columns are added.
The job ends by comparing every table's row count with Postgres and fails on
any mismatch.

Env: NBFC_PG_READER_PASSWORD (Yeedu workspace secret), optional NBFC_PG_URL.
"""
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PG_URL = os.environ.get("NBFC_PG_URL", "jdbc:postgresql://10.50.13.43:55432/nbfc10k_dirty")
PG_DB = PG_URL.rsplit("/", 1)[-1]
PG_USER = os.environ.get("NBFC_PG_USER", "bronze_reader")
PG_PASSWORD = os.environ["NBFC_PG_READER_PASSWORD"]

BRONZE_DB = "bronze_nbfc"
AUDIT_DB = "audit_nbfc"
WAREHOUSE = "s3a://warehouse"

spark = SparkSession.builder.appName("nbfc_01_bronze").enableHiveSupport().getOrCreate()


def pg(query):
    return (spark.read.format("jdbc")
            .option("url", PG_URL)
            .option("driver", "org.postgresql.Driver")
            .option("user", PG_USER)
            .option("password", PG_PASSWORD)
            .option("fetchsize", "10000")
            .option("query", query)
            .load())


def sql_str(value):
    return "'" + (value or "").replace("\\", "\\\\").replace("'", "\\'") + "'"


def target(schema, table):
    if schema == "_ground_truth":
        return AUDIT_DB, table
    if schema == "_catalog":
        return BRONZE_DB, f"catalog__{table}"
    return BRONZE_DB, f"{schema}__{table}"


source_tables = [(r.table_schema, r.table_name) for r in pg(
    "select table_schema, table_name from information_schema.tables "
    "where table_type = 'BASE TABLE' "
    "and table_schema not in ('pg_catalog', 'information_schema') "
    "order by 1, 2").collect()]
catalog = {r.table_name: r for r in pg("select * from _catalog.tables").collect()}
print(f"source {PG_DB}: {len(source_tables)} tables")

spark.sql(f"CREATE DATABASE IF NOT EXISTS {BRONZE_DB} COMMENT "
          f"{sql_str('NBFC bronze: raw copy of Postgres ' + PG_DB)} LOCATION '{WAREHOUSE}/{BRONZE_DB}.db'")
spark.sql(f"CREATE DATABASE IF NOT EXISTS {AUDIT_DB} COMMENT "
          f"{sql_str('NBFC answer key (_ground_truth). Validation only, not for evaluation users.')} "
          f"LOCATION '{WAREHOUSE}/{AUDIT_DB}.db'")

ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
report = []
for schema, table in source_tables:
    db, name = target(schema, table)
    fq = f"{db}.{name}"
    source = f"{schema}.{table}"
    df = (pg(f'select * from "{schema}"."{table}"')
          .withColumn("_ingested_at", F.lit(ingested_at))
          .withColumn("_source", F.lit(f"postgres://{PG_DB}/{source}")))
    df.write.mode("overwrite").format("parquet").saveAsTable(fq)

    meta = catalog.get(source)
    comment = (meta.description or f"{meta.concept}: {meta.grain}") if meta else f"raw copy of {source}"
    props = {
        "layer": "audit" if db == AUDIT_DB else "bronze",
        "source.system": schema,
        "source.table": source,
        "source.db": PG_DB,
        "ingested_at": ingested_at,
    }
    if meta:
        props["grain"] = meta.grain or ""
        props["source_ids"] = meta.source_ids or ""
    spark.sql(f"COMMENT ON TABLE {fq} IS {sql_str(comment)}")
    spark.sql(f"ALTER TABLE {fq} SET TBLPROPERTIES ("
              + ", ".join(f"{sql_str(k)}={sql_str(v)}" for k, v in props.items()) + ")")

    pg_rows = pg(f'select count(*) as n from "{schema}"."{table}"').collect()[0]["n"]
    hms_rows = spark.table(fq).count()
    report.append((fq, pg_rows, hms_rows))
    print(f"{'OK ' if pg_rows == hms_rows else 'BAD'} {fq:55s} postgres={pg_rows:>8} hms={hms_rows:>8}")

bad = [r for r in report if r[1] != r[2]]
bronze_rows = sum(r[2] for r in report if r[0].startswith(BRONZE_DB + ".") and "catalog__" not in r[0])
print(f"\ntables: {len(report)}  mismatches: {len(bad)}  bronze source rows: {bronze_rows}")
if bad:
    sys.exit(1)

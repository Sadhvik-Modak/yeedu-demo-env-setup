"""Phase 2 smoke test: can the Yeedu cluster read the raw Postgres source?"""
import os

from pyspark.sql import SparkSession

PG_URL = os.environ.get("NBFC_PG_URL", "jdbc:postgresql://10.50.13.43:55432/nbfc10k_dirty")

spark = SparkSession.builder.appName("nbfc_00_smoke_jdbc").enableHiveSupport().getOrCreate()
password = os.environ.get("NBFC_PG_READER_PASSWORD")
print("NBFC_PG_READER_PASSWORD present:", bool(password))

df = (spark.read.format("jdbc")
      .option("url", PG_URL)
      .option("driver", "org.postgresql.Driver")
      .option("user", "bronze_reader")
      .option("password", password or "")
      .option("query", "select count(*) as loans from lms_legacy.loan_mstr")
      .load())
print("loan_mstr rows:", df.collect()[0]["loans"])
print("hive databases:", [r[0] for r in spark.sql("show databases").collect()])

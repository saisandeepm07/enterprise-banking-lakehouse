# Databricks notebook source
import uuid
from pyspark.sql import functions as F

CATALOG = "bank_dev"
LANDING = f"/Volumes/{CATALOG}/landing"
STATE   = f"/Volumes/{CATALOG}/ops/pipeline_state"
RUN_ID  = str(uuid.uuid4())

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.ops.pipeline_state")

def ingest(source_system, folder, table, fmt):
    checkpoint = f"{STATE}/bronze/{table}"
    df = (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", fmt)
            .option("cloudFiles.schemaLocation", f"{checkpoint}/_schema")
            .option("header", "true")
            .load(f"{LANDING}/{folder}")
            .select("*",
                    F.lit(source_system).alias("_source_system"),
                    F.col("_metadata.file_path").alias("_source_file"),
                    F.col("_metadata.file_modification_time").alias("_file_modified_at"),
                    F.current_timestamp().alias("_ingested_at"),
                    F.lit(RUN_ID).alias("_load_run_id")))
    query = (df.writeStream
               .option("checkpointLocation", checkpoint)
               .trigger(availableNow=True)
               .toTable(f"{CATALOG}.bronze.{table}"))
    query.awaitTermination()
    rows = spark.table(f"{CATALOG}.bronze.{table}").count()
    print(f"✅ {table:26s} total rows now: {rows:,}")

print("Run ID:", RUN_ID)


# COMMAND ----------

SOURCES = [
    ("CBS",   "cbs/customers",          "cbs_customers",          "csv"),
    ("CBS",   "cbs/accounts",           "cbs_accounts",           "csv"),
    ("CARDS", "cards/card_master",      "cards_card_master",      "csv"),
    ("LOS",   "los/loans",              "los_loans",              "csv"),
    ("LOS",   "los/loan_payments",      "los_loan_payments",      "csv"),
    ("EXT",   "ext/sanctions",          "ext_sanctions",          "csv"),
    ("EXT",   "ext/fx_rates",           "ext_fx_rates",           "csv"),
    ("PAY",   "pay/transfers",          "pay_transfers",          "json"),
    ("PAY",   "pay/transfers_control",  "pay_transfers_control",  "json"),
    ("CARDS", "cards/card_txn",         "cards_card_txn",         "json"),
]

for source_system, folder, table, fmt in SOURCES:
    ingest(source_system, folder, table, fmt)

# COMMAND ----------

# ===== Check: how many rows are in each bronze table? =====
tables = sorted(r.tableName for r in spark.sql(f"SHOW TABLES IN {CATALOG}.bronze").collect())
for t in tables:
    print(f"✅ {t:26s} rows: {spark.table(f'{CATALOG}.bronze.{t}').count():,}")
print("\nTotal bronze tables:", len(tables))

# COMMAND ----------

# ===== Control checks: does every file match its trailer / control file? =====
CSV_TABLES = ["cbs_customers", "cbs_accounts", "cards_card_master", "los_loans",
              "los_loan_payments", "ext_sanctions", "ext_fx_rates"]

checks = None
for t in CSV_TABLES:
    df  = spark.table(f"{CATALOG}.bronze.{t}")
    key = df.columns[0]                                   # the trailer lands in the first column
    is_trailer = F.col(key).startswith("TRAILER|")
    c = (df.groupBy("_source_file")
           .agg(F.sum(F.when(~is_trailer, 1).otherwise(0)).alias("rows_received"),
                F.max(F.when(is_trailer, F.col(key))).alias("trailer"))
           .withColumn("expected_rows", F.regexp_extract("trailer", r"record_count=(\d+)", 1).cast("long"))
           .withColumn("table_name", F.lit(t))
           .drop("trailer"))
    checks = c if checks is None else checks.unionByName(c)

# Transfers: each day's JSON file vs its .ctl control file (matched by the date in the file name)
tr = (spark.table(f"{CATALOG}.bronze.pay_transfers")
        .groupBy("_source_file").agg(F.count("*").alias("rows_received"))
        .withColumn("file_date", F.regexp_extract("_source_file", r"(\d{8})", 1)))
ctl = (spark.table(f"{CATALOG}.bronze.pay_transfers_control")
         .select(F.regexp_extract("_source_file", r"(\d{8})", 1).alias("file_date"),
                 F.col("record_count").cast("long").alias("expected_rows")))
tr_checks = (tr.join(ctl, "file_date", "left")
               .withColumn("table_name", F.lit("pay_transfers"))
               .drop("file_date"))

result = (checks.unionByName(tr_checks)
            .withColumn("status", F.when(F.col("rows_received") == F.col("expected_rows"), "PASS")
                                   .otherwise("FAIL"))
            .withColumn("checked_at", F.current_timestamp())
            .withColumn("load_run_id", F.lit(RUN_ID))
            .select("table_name", "_source_file", "expected_rows", "rows_received",
                    "status", "checked_at", "load_run_id"))

result.write.mode("overwrite").saveAsTable(f"{CATALOG}.ops.file_control_checks")

summary = result.groupBy("table_name", "status").agg(F.count("*").alias("files"),
                                                      F.sum("rows_received").alias("rows"))
display(summary.orderBy("table_name"))
fails = result.filter("status = 'FAIL'").count()
print("🚨 FILES THAT FAILED:", fails if fails else "none, all files match their trailers ✅")
# Databricks notebook source
from pyspark.sql import functions as F

CATALOG = "bank_dev"

def bronze(table):
    """Read a bronze table."""
    return spark.table(f"{CATALOG}.bronze.{table}")

def check(name, actual):
    """Compare a result with the answer key and print PASS / FAIL."""
    row = (spark.table(f"{CATALOG}.ops.test_expected_results")
                .filter(F.col("check_name") == name).first())
    expected = row["expected_value"] if row else "?"
    status = "✅ PASS" if str(actual) == str(expected) else "🚨 FAIL"
    print(f"{status}  {name:28s} expected {expected:>8}  got {actual}")

print("Silver setup ready")

# COMMAND ----------

# ===== Silver: customers =====
raw = bronze("cbs_customers").filter(~F.col("customer_id").startswith("TRAILER|"))   # 1. drop the trailer
rows_in = raw.count()

dedup = raw.dropDuplicates(["customer_id"])                                         # 2. one row per customer

clean_city = F.initcap(F.trim(F.col("city")))                                       # 3. "  chicago " -> "Chicago"

customers = (dedup
    .withColumn("city_was_fixed", F.col("city") != clean_city)
    .withColumn("city", clean_city)
    .withColumn("date_of_birth", F.to_date("date_of_birth"))                        # 4. text -> real dates
    .withColumn("onboarded_date", F.to_date("onboarded_date"))
    .withColumn("dq_flag", F.when(F.col("date_of_birth").isNull(), "missing_dob"))  # 5. flag, don't delete
    .withColumn("_silver_loaded_at", F.current_timestamp())
    .select("customer_id", "first_name", "last_name", "date_of_birth", "city",
            "segment", "risk_rating", "onboarded_date", "dq_flag",
            "city_was_fixed", "_source_file", "_silver_loaded_at"))

customers.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.silver.customers")

# ----- Check against the answer key -----
silver = spark.table(f"{CATALOG}.silver.customers")
check("customers_duplicate_rows",  rows_in - silver.count())
check("customers_bad_city_format", silver.filter("city_was_fixed").count())
check("customers_missing_dob",     silver.filter("dq_flag = 'missing_dob'").count())
check("customers_unique",          silver.count())
display(silver.limit(10))

# COMMAND ----------

# ===== Silver: accounts =====
raw = bronze("cbs_accounts").filter(~F.col("account_id").startswith("TRAILER|"))   # 1. drop the trailer

accounts = (raw
    .withColumn("type_was_fixed", F.col("account_type") == "CHK")
    .withColumn("account_type", F.when(F.col("account_type") == "CHK", "CHECKING")   # 2. fix short code
                                 .otherwise(F.col("account_type")))
    .withColumn("opening_balance", F.col("opening_balance").cast("decimal(18,2)"))  # 3. text -> money
    .withColumn("opened_date", F.to_date("opened_date"))
    .withColumn("_silver_loaded_at", F.current_timestamp()))

# 4. Orphans: accounts whose customer is NOT in silver.customers
known = spark.table(f"{CATALOG}.silver.customers").select("customer_id")
orphans = accounts.join(known, "customer_id", "left_anti").withColumn("reject_reason", F.lit("orphan_customer"))
good    = accounts.join(known, "customer_id", "left_semi")

cols = ["account_id", "customer_id", "account_type", "currency", "opened_date", "status",
        "opening_balance", "type_was_fixed", "_source_file", "_silver_loaded_at"]
good.select(cols).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.silver.accounts")
orphans.select(cols + ["reject_reason"]).write.mode("overwrite").option("overwriteSchema", "true") \
       .saveAsTable(f"{CATALOG}.silver.accounts_quarantine")

# ----- Check against the answer key -----
total = accounts.agg(F.sum("opening_balance")).first()[0]
check("accounts_rows",          accounts.count())
check("accounts_orphan",        spark.table(f"{CATALOG}.silver.accounts_quarantine").count())
check("accounts_bad_type",      accounts.filter("type_was_fixed").count())
check("accounts_closed",        accounts.filter("status = 'CLOSED'").count())
check("accounts_total_balance", float(total))
print(f"\nClean accounts in silver: {spark.table(f'{CATALOG}.silver.accounts').count():,}")

# COMMAND ----------

# ===== Silver: cards (with PCI masking) =====
BUSINESS_DATE = "2026-12-01"

raw = bronze("cards_card_master").filter(~F.col("card_id").startswith("TRAILER|"))   # 1. drop the trailer

# 2. Account status for every account (clean + quarantined), to spot cards on closed accounts
acct_status = (spark.table(f"{CATALOG}.silver.accounts").select("account_id", "status")
               .unionByName(spark.table(f"{CATALOG}.silver.accounts_quarantine").select("account_id", "status"))
               .withColumnRenamed("status", "account_status"))

cards = (raw
    .withColumn("card_number_masked",                                              # 3. 4000 **** **** 7823
                F.concat(F.substring("card_number", 1, 4), F.lit(" **** **** "), F.substring("card_number", -4, 4)))
    .withColumn("expiry_date", F.to_date("expiry_date"))
    .withColumn("daily_limit", F.col("daily_limit").cast("int"))
    .join(acct_status, "account_id", "left")
    .withColumn("dq_flag",                                                         # 4. flag, don't delete
        F.when((F.col("status") == "ACTIVE") & (F.col("expiry_date") < F.lit(BUSINESS_DATE)), "expired_but_active")
         .when(F.col("account_status") == "CLOSED", "card_on_closed_account"))
    .withColumn("_silver_loaded_at", F.current_timestamp())
    .select("card_id", "account_id", "card_number_masked", "network", "card_type",   # NO full card number!
            "expiry_date", "status", "daily_limit", "account_status", "dq_flag",
            "_source_file", "_silver_loaded_at"))

cards.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.silver.cards")

# ----- Check against the answer key -----
silver = spark.table(f"{CATALOG}.silver.cards")
check("cards_rows",               silver.count())
check("cards_expired_but_active", silver.filter("dq_flag = 'expired_but_active'").count())
check("cards_on_closed_accounts", silver.filter("account_status = 'CLOSED'").count())
print("\nFull card number column in silver?", "card_number" in silver.columns, "(must be False 🔐)")
display(silver.select("card_id", "card_number_masked", "network", "status", "dq_flag").limit(10))

# COMMAND ----------

# ===== Silver: loans =====
raw_loans = bronze("los_loans").filter(~F.col("loan_id").startswith("TRAILER|"))

loans = (raw_loans
    .withColumn("principal",       F.col("principal").cast("decimal(18,2)"))
    .withColumn("interest_rate",   F.col("interest_rate").cast("decimal(5,2)"))
    .withColumn("term_months",     F.col("term_months").cast("int"))
    .withColumn("monthly_payment", F.col("monthly_payment").cast("decimal(18,2)"))
    .withColumn("start_date",      F.to_date("start_date"))
    .withColumn("dq_flag", F.when(F.col("interest_rate").isNull(), "missing_interest_rate"))   # flag, don't delete
    .withColumn("_silver_loaded_at", F.current_timestamp())
    .select("loan_id", "customer_id", "account_id", "loan_type", "principal", "interest_rate",
            "term_months", "start_date", "monthly_payment", "dq_flag", "_source_file", "_silver_loaded_at"))
loans.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.silver.loans")

# ===== Silver: loan payments =====
raw_pay = bronze("los_loan_payments").filter(~F.col("payment_id").startswith("TRAILER|"))
rows_in = raw_pay.count()

payments = (raw_pay.dropDuplicates(["payment_id"])                    # remove payments sent twice
    .withColumn("installment_no", F.col("installment_no").cast("int"))
    .withColumn("due_date",       F.to_date("due_date"))
    .withColumn("amount_due",     F.col("amount_due").cast("decimal(18,2)"))
    .withColumn("amount_paid",    F.col("amount_paid").cast("decimal(18,2)"))
    .withColumn("paid_date",      F.to_date("paid_date"))             # empty = not paid yet
    .withColumn("_silver_loaded_at", F.current_timestamp())
    .select("payment_id", "loan_id", "installment_no", "due_date", "amount_due",
            "amount_paid", "paid_date", "_source_file", "_silver_loaded_at"))
payments.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.silver.loan_payments")

# ----- Check against the answer key -----
s_loans = spark.table(f"{CATALOG}.silver.loans")
s_pay   = spark.table(f"{CATALOG}.silver.loan_payments")
check("loans_rows",               s_loans.count())
check("loans_missing_rate",       s_loans.filter("dq_flag = 'missing_interest_rate'").count())
check("loan_payments_rows",       rows_in)
check("loan_payments_duplicates", rows_in - s_pay.count())
print(f"\nUnpaid installments (amount_paid = 0): {s_pay.filter('amount_paid = 0').count():,}")

# COMMAND ----------

# ===== Silver: transfers =====
from pyspark.sql import Window

raw = bronze("pay_transfers")
rows_in = raw.count()

# 1. One row per transfer_id (if a copy differs, keep the lowest amount so a bad value is never hidden)
w = Window.partitionBy("transfer_id").orderBy(F.col("amount").cast("decimal(18,2)").asc())
dedup = raw.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

typed = (dedup
    .withColumn("txn_time", F.to_timestamp("txn_time"))                  # 2. text -> real timestamp
    .withColumn("amount",   F.col("amount").cast("decimal(18,2)"))       #    text -> money
    .withColumn("txn_date", F.to_date("txn_time"))
    .withColumn("_silver_loaded_at", F.current_timestamp()))

cols = ["transfer_id", "txn_time", "txn_date", "from_account_id", "to_account_id", "transfer_type",
        "amount", "currency", "counterparty_country", "channel", "_source_file", "_silver_loaded_at"]

good = typed.filter("amount > 0")                                        # 3. good transfers
bad  = typed.filter("amount <= 0 OR amount IS NULL").withColumn("reject_reason", F.lit("invalid_amount"))

good.select(cols).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.silver.transfers")
bad.select(cols + ["reject_reason"]).write.mode("overwrite").option("overwriteSchema", "true") \
   .saveAsTable(f"{CATALOG}.silver.transfers_quarantine")

# ----- Check against the answer key -----
s_tr = spark.table(f"{CATALOG}.silver.transfers")
s_q  = spark.table(f"{CATALOG}.silver.transfers_quarantine")
check("transfers_rows",       rows_in)
check("transfers_duplicates", rows_in - dedup.count())
check("transfers_bad_amount", s_q.count())
print(f"\nClean transfers in silver: {s_tr.count():,}")
display(s_tr.groupBy("transfer_type").agg(F.count("*").alias("transfers"),
                                         F.round(F.sum("amount"), 2).alias("total_usd"))
            .orderBy(F.desc("transfers")))

# COMMAND ----------

# ===== Silver: sanctions watch list =====
sanctions = (bronze("ext_sanctions").filter(~F.col("list_id").startswith("TRAILER|"))
    .withColumn("date_of_birth", F.to_date("date_of_birth"))
    .withColumn("listed_date",   F.to_date("listed_date"))
    .withColumn("name_key", F.upper(F.trim(F.col("full_name"))))          # "Emma Chen" -> "EMMA CHEN"
    .withColumn("_silver_loaded_at", F.current_timestamp())
    .select("list_id", "full_name", "name_key", "date_of_birth", "country", "program",
            "listed_date", "_source_file", "_silver_loaded_at"))
sanctions.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.silver.sanctions_list")

# ===== Silver: FX rates =====
fx = (bronze("ext_fx_rates").filter(~F.col("business_date").startswith("TRAILER|"))
    .withColumn("business_date", F.to_date("business_date"))
    .withColumn("rate_to_usd",   F.col("rate_to_usd").cast("decimal(18,6)"))   # 6 decimals: 0.006700
    .withColumn("_silver_loaded_at", F.current_timestamp())
    .select("business_date", "currency", "rate_to_usd", "_source_file", "_silver_loaded_at"))
fx.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.silver.fx_rates")

# ----- Check against the answer key -----
check("sanctions_list_rows", spark.table(f"{CATALOG}.silver.sanctions_list").count())
check("fx_currencies",       spark.table(f"{CATALOG}.silver.fx_rates").count())
display(spark.table(f"{CATALOG}.silver.fx_rates").select("currency", "rate_to_usd"))

# COMMAND ----------

# ===== Silver: live card payments (STREAMING) =====
STATE  = f"/Volumes/{CATALOG}/ops/pipeline_state"
fx_now = spark.table(f"{CATALOG}.silver.fx_rates").select("currency", "rate_to_usd")

live = (spark.readStream.table(f"{CATALOG}.bronze.cards_card_txn")         # only NEW bronze rows
    .withColumn("event_time", F.to_timestamp("event_time"))                 # 1. real timestamp
    .withWatermark("event_time", "10 minutes")                              #    remember IDs for 10 min
    .dropDuplicatesWithinWatermark(["txn_id"])                              # 2. remove resent events
    .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
    .join(F.broadcast(fx_now), "currency", "left")                          # 4. look up the FX rate
    .withColumn("amount_usd", (F.col("amount") * F.col("rate_to_usd")).cast("decimal(18,2)"))
    .withColumn("card_number_masked",                                       # 3. PCI masking 🔐
                F.concat(F.substring("card_number", 1, 4), F.lit(" **** **** "), F.substring("card_number", -4, 4)))
    .withColumn("txn_date", F.to_date("event_time"))
    .withColumn("_silver_loaded_at", F.current_timestamp())
    .select("txn_id", "event_time", "txn_date", "card_id", "card_number_masked", "merchant_name", "mcc",
            "merchant_country", "amount", "currency", "amount_usd", "channel", "auth_status",
            "_source_file", "_silver_loaded_at"))                           # NO full card number

query = (live.writeStream
    .option("checkpointLocation", f"{STATE}/silver/card_txn")               # the stream's bookmark
    .trigger(availableNow=True)                                             # process what's new, then stop
    .toTable(f"{CATALOG}.silver.card_txn"))
query.awaitTermination()

# ----- Check against the answer key -----
s_txn = spark.table(f"{CATALOG}.silver.card_txn")
bronze_rows = bronze("cards_card_txn").count()
check("card_txn_rows",       bronze_rows)
check("card_txn_duplicates", bronze_rows - s_txn.count())
print("\nFull card number column in silver?", "card_number" in s_txn.columns, "(must be False 🔐)")
display(s_txn.filter("currency != 'USD'")
             .select("event_time", "card_number_masked", "merchant_country", "amount", "currency", "amount_usd")
             .limit(10))
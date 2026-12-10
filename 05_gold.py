# Databricks notebook source
# Cell 1: setup
CATALOG = "bank_dev"
spark.sql(f"USE CATALOG {CATALOG}")

def silver(table):
    return spark.table(f"{CATALOG}.silver.{table}")

# show the answer key, so we know what Gold must match
key = spark.table(f"{CATALOG}.ops.test_expected_results")
print(key.columns)
display(key)

# COMMAND ----------

# Cell 2: checker helper + list all answer-key names
def check(name, actual):
    row = key.filter(f"check_name = '{name}'").collect()
    if not row:
        print(f"⚠️ {name}: not in answer key")
        return
    expected = row[0]["expected_value"]
    ok = str(actual) == expected
    print(f"{'✅ PASS' if ok else '🚨 FAIL'}  {name}: got {actual}, expected {expected}")

# print every check name and its answer
for r in key.orderBy("check_name").collect():
    print(r["check_name"], "=", r["expected_value"])

# COMMAND ----------

# Cell 2: checker helper + list all answer-key names
def check(name, actual):
    row = key.filter(f"check_name = '{name}'").collect()
    if not row:
        print(f"⚠️ {name}: not in answer key")
        return
    expected = row[0]["expected_value"]
    ok = str(actual) == expected
    print(f"{'✅ PASS' if ok else '🚨 FAIL'}  {name}: got {actual}, expected {expected}")

# print every check name and its answer
for r in key.orderBy("check_name").collect():
    print(r["check_name"], "=", r["expected_value"])

# COMMAND ----------

# Cell 3: look at the loan tables before building Gold
for t in ["loans", "loan_payments"]:
    print(f"===== silver.{t} =====")
    silver(t).printSchema()
    silver(t).limit(3).show(truncate=False)

# COMMAND ----------

# Cell 4: Gold - loan DPD (Days Past Due)
from pyspark.sql import functions as F
BUSINESS_DATE = "2026-12-01"

# 1. unpaid installments that were already due
pay = silver("loan_payments")
unpaid = pay.filter(F.col("paid_date").isNull() &
                    (F.col("due_date") < F.lit(BUSINESS_DATE)))

# 2. per loan: oldest unpaid date, how many missed, how much overdue
late = (unpaid.groupBy("loan_id")
        .agg(F.min("due_date").alias("oldest_unpaid_due_date"),
             F.count("*").alias("missed_installments"),
             F.sum("amount_due").alias("overdue_amount"))
        .withColumn("dpd", F.datediff(F.lit(BUSINESS_DATE).cast("date"),
                                      F.col("oldest_unpaid_due_date"))))

# 3. attach to every loan, loans with nothing late = 0 days
dpd = (silver("loans").join(late, "loan_id", "left")
       .withColumn("dpd", F.coalesce("dpd", F.lit(0)))
       .withColumn("missed_installments", F.coalesce("missed_installments", F.lit(0)))
       .withColumn("overdue_amount", F.coalesce("overdue_amount", F.lit(0)))
       .withColumn("dpd_bucket",
           F.when(F.col("dpd") == 0, "current")
            .when(F.col("dpd") <= 30, "1-30")
            .when(F.col("dpd") <= 60, "31-60")
            .when(F.col("dpd") <= 90, "61-90")
            .otherwise("90+"))
       .withColumn("as_of_date", F.lit(BUSINESS_DATE).cast("date")))

dpd.write.mode("overwrite").option("overwriteSchema", "true") \
   .saveAsTable(f"{CATALOG}.gold.loan_dpd")

# 4. check against the answer key
g = spark.table(f"{CATALOG}.gold.loan_dpd")
for b in ["1-30", "31-60", "61-90", "90+"]:
    check(f"loans_dpd_{b}", g.filter(F.col("dpd_bucket") == b).count())
display(g.groupBy("dpd_bucket").count().orderBy("dpd_bucket"))

# COMMAND ----------

# Cell 5: see the columns of the tables Customer 360 needs
for t in ["customers", "accounts", "cards", "loans"]:
    print(t, "→", silver(t).columns)

# COMMAND ----------

# Cell 6: look at the FX rates and which currencies accounts use
display(silver("fx_rates"))
display(silver("accounts").groupBy("currency").count())

# COMMAND ----------

# Cell 7: Gold - Customer 360 (one row per customer)
cust = silver("customers")
acc  = silver("accounts")

# 1. accounts per customer: how many, how many open, total money
acc_agg = acc.groupBy("customer_id").agg(
    F.count("*").alias("num_accounts"),
    F.sum(F.when(F.upper("status") != "CLOSED", 1).otherwise(0)).alias("open_accounts"),
    F.sum("opening_balance").alias("total_balance_usd"))

# 2. cards per customer (card -> account -> customer)
card_agg = (silver("cards").join(acc.select("account_id", "customer_id"), "account_id")
            .groupBy("customer_id").agg(F.count("*").alias("num_cards")))

# 3. loans per customer, using our Gold DPD table
loan_agg = (spark.table(f"{CATALOG}.gold.loan_dpd").groupBy("customer_id").agg(
    F.count("*").alias("num_loans"),
    F.sum("principal").alias("total_borrowed"),
    F.sum("overdue_amount").alias("total_overdue"),
    F.max("dpd").alias("worst_dpd")))

# 4. put it all together, customers with nothing get 0
c360 = (cust.join(acc_agg, "customer_id", "left")
            .join(card_agg, "customer_id", "left")
            .join(loan_agg, "customer_id", "left")
            .fillna(0, subset=["num_accounts", "open_accounts", "total_balance_usd",
                               "num_cards", "num_loans", "total_borrowed",
                               "total_overdue", "worst_dpd"])
            .withColumn("full_name", F.concat_ws(" ", "first_name", "last_name"))
            .withColumn("has_bad_loan", F.col("worst_dpd") > 90)
            .withColumn("as_of_date", F.lit(BUSINESS_DATE).cast("date"))
            .select("customer_id", "full_name", "city", "segment", "risk_rating",
                    "num_accounts", "open_accounts", "total_balance_usd",
                    "num_cards", "num_loans", "total_borrowed", "total_overdue",
                    "worst_dpd", "has_bad_loan", "dq_flag", "as_of_date"))

c360.write.mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(f"{CATALOG}.gold.customer_360")

# 5. checks: nothing lost, money adds up
g = spark.table(f"{CATALOG}.gold.customer_360")
check("customers_unique", g.count())
print("balance  gold:", g.agg(F.sum("total_balance_usd")).first()[0],
      "| silver:", acc.agg(F.sum("opening_balance")).first()[0])
print("loans    gold:", g.agg(F.sum("num_loans")).first()[0],
      "| silver:", silver("loans").count())
print("bad-loan customers:", g.filter("has_bad_loan").count())
display(g.orderBy(F.desc("total_balance_usd")).limit(10))

# COMMAND ----------

# Cell 8: columns for AML
for t in ["sanctions_list", "transfers"]:
    print(t, "→", silver(t).columns)
display(silver("transfers").limit(5))

# COMMAND ----------

# Cell 9: AML 1 - sanctions screening
import json

# 1. make the same "name key" for customers: "  omar smith " -> "OMAR SMITH"
cust = silver("customers").withColumn(
    "name_key", F.upper(F.trim(F.concat_ws(" ", "first_name", "last_name"))))
sanc = silver("sanctions_list").select("list_id", "name_key", "date_of_birth", "program")

# 2. name-only match (too many - shows why DOB is needed)
print("name-only matches:", cust.join(sanc, "name_key").count())

# 3. real match: name AND date of birth
hits = (cust.join(sanc, ["name_key", "date_of_birth"])
            .select("customer_id", "first_name", "last_name", "date_of_birth",
                    "list_id", "program")
            .withColumn("alert_type", F.lit("SANCTIONS_MATCH")))

hits.write.mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(f"{CATALOG}.gold.aml_sanctions_hits")

# 4. checks
ids = sorted(r.customer_id for r in hits.select("customer_id").distinct().collect())
check("aml_sanctions_hits", len(ids))
check("aml_sanctions_customer_ids", json.dumps(ids))
display(hits)

# COMMAND ----------

# Cell 10: AML 2 - structuring (many cash deposits just under $10,000)
cash = silver("transfers").filter(
    (F.col("transfer_type") == "CASH_DEPOSIT") &
    (F.col("amount") >= 9000) & (F.col("amount") < 10000))

struct = (cash.groupBy("to_account_id")
          .agg(F.count("*").alias("near_10k_deposits"),
               F.sum("amount").alias("total_amount"),
               F.min("txn_date").alias("first_date"),
               F.max("txn_date").alias("last_date"))
          .filter(F.col("near_10k_deposits") >= 3)
          .withColumnRenamed("to_account_id", "account_id")
          .withColumn("alert_type", F.lit("STRUCTURING")))

struct.write.mode("overwrite").option("overwriteSchema", "true") \
      .saveAsTable(f"{CATALOG}.gold.aml_structuring")

ids = sorted(r.account_id for r in struct.collect())
check("aml_structuring_accounts", json.dumps(ids))
display(struct.orderBy(F.desc("near_10k_deposits")))

# COMMAND ----------

# Cell 11: AML 3 - circular money loops A -> B -> C -> A
# only transfers between our own bank accounts (both sides start with "A")
t = (silver("transfers")
     .filter(F.col("from_account_id").startswith("A") & F.col("to_account_id").startswith("A"))
     .select("transfer_id", "from_account_id", "to_account_id", "amount", "txn_time"))

t1 = t.toDF("id1", "a",  "b",  "amt1", "time1")   # A -> B
t2 = t.toDF("id2", "b2", "c",  "amt2", "time2")   # B -> C
t3 = t.toDF("id3", "c3", "a3", "amt3", "time3")   # C -> A

loops = (t1.join(t2, t1.b == t2.b2)                              # B continues
           .join(t3, (t2.c == t3.c3) & (t3.a3 == t1.a))          # C goes back to A
           .filter((F.col("a") != F.col("b")) & (F.col("b") != F.col("c"))
                   & (F.col("a") != F.col("c")))                 # 3 different accounts
           .withColumn("loop_key", F.array_join(F.array_sort(F.array("a", "b", "c")), "-"))
           .dropDuplicates(["loop_key"])                         # same circle counted once
           .select("loop_key", "a", "b", "c", "amt1", "amt2", "amt3", "time1", "time2", "time3")
           .withColumn("alert_type", F.lit("CIRCULAR_LOOP")))

loops.write.mode("overwrite").option("overwriteSchema", "true") \
     .saveAsTable(f"{CATALOG}.gold.aml_circular_loops")

# checks
check("aml_circular_loops", loops.count())
accts = sorted({r[c] for r in loops.collect() for c in ["a", "b", "c"]})
check("aml_loop_accounts", json.dumps(accts))
display(loops)

# COMMAND ----------

# Cell 11: AML 3 - circular money loops A -> B -> C -> A
t = (silver("transfers")
     .filter(F.col("from_account_id").startswith("A") & F.col("to_account_id").startswith("A"))
     .select("transfer_id", "from_account_id", "to_account_id", "amount", "txn_time"))

t1 = t.toDF("id1", "a",  "b",  "amt1", "time1")   # A -> B
t2 = t.toDF("id2", "b2", "c",  "amt2", "time2")   # B -> C
t3 = t.toDF("id3", "c3", "a3", "amt3", "time3")   # C -> A

loops = (t1.join(t2, t1.b == t2.b2)
           .join(t3, (t2.c == t3.c3) & (t3.a3 == t1.a))
           .filter((F.col("a") != F.col("b")) & (F.col("b") != F.col("c"))
                   & (F.col("a") != F.col("c")))
           # NEW rule 1: almost the same money goes round (within 10%)
           .withColumn("min_amt", F.least("amt1", "amt2", "amt3"))
           .withColumn("max_amt", F.greatest("amt1", "amt2", "amt3"))
           .filter(F.col("max_amt") <= F.col("min_amt") * 1.10)
           # NEW rule 2: whole circle within 7 days
           .withColumn("span_hours",
               (F.greatest("time1", "time2", "time3").cast("long")
                - F.least("time1", "time2", "time3").cast("long")) / 3600)
           .filter(F.col("span_hours") <= 7 * 24)
           .withColumn("loop_key", F.array_join(F.array_sort(F.array("a", "b", "c")), "-"))
           .dropDuplicates(["loop_key"])
           .select("loop_key", "a", "b", "c", "amt1", "amt2", "amt3", "span_hours")
           .withColumn("alert_type", F.lit("CIRCULAR_LOOP")))

loops.write.mode("overwrite").option("overwriteSchema", "true") \
     .saveAsTable(f"{CATALOG}.gold.aml_circular_loops")

check("aml_circular_loops", loops.count())
accts = sorted({r[c] for r in loops.collect() for c in ["a", "b", "c"]})
check("aml_loop_accounts", json.dumps(accts))
display(loops)

# COMMAND ----------

# Cell 12: explore wires - which countries, how many, how big?
wires = silver("transfers").filter(F.col("transfer_type") == "WIRE")
display(wires.groupBy("counterparty_country")
             .agg(F.count("*").alias("num_wires"),
                  F.round(F.max("amount"), 2).alias("biggest"),
                  F.round(F.avg("amount"), 2).alias("average"))
             .orderBy("num_wires"))

# COMMAND ----------

# Cell 13: AML 4 - high-risk wires
HIGH_RISK = ["KP", "IR", "SY", "CU", "RU", "VE", "MM", "AF"]   # sanctioned / weak-AML countries

hr = (silver("transfers")
      .filter((F.col("transfer_type") == "WIRE") &
              F.col("counterparty_country").isin(HIGH_RISK) &
              (F.col("amount") >= 10000))
      .select("transfer_id", "txn_time", "from_account_id", "to_account_id",
              "amount", "counterparty_country", "channel")
      .withColumn("alert_type", F.lit("HIGH_RISK_WIRE")))

hr.write.mode("overwrite").option("overwriteSchema", "true") \
  .saveAsTable(f"{CATALOG}.gold.aml_high_risk_wires")

check("aml_high_risk_wires", hr.count())
display(hr.orderBy(F.desc("amount")))

# COMMAND ----------

# Cell 14: one combined AML alert list for the investigators
def alerts(table, entity_type, entity_col, amount, detail, severity):
    df = spark.table(f"{CATALOG}.gold.{table}")
    amt = F.col(amount) if amount else F.lit(None)
    return df.select(
        F.col("alert_type"),
        F.lit(entity_type).alias("entity_type"),
        F.col(entity_col).cast("string").alias("entity_id"),
        amt.cast("decimal(18,2)").alias("amount"),
        detail.alias("detail"),
        F.lit(severity).alias("severity"))

a1 = alerts("aml_sanctions_hits", "CUSTOMER", "customer_id", None,
            F.concat_ws(" ", F.lit("on list"), "list_id"), "CRITICAL")
a2 = alerts("aml_structuring", "ACCOUNT", "account_id", "total_amount",
            F.concat_ws(" ", "near_10k_deposits", F.lit("cash deposits")), "HIGH")
a3 = alerts("aml_circular_loops", "ACCOUNT_GROUP", "loop_key", "amt1",
            F.lit("money loop A-B-C-A"), "HIGH")
a4 = alerts("aml_high_risk_wires", "ACCOUNT", "from_account_id", "amount",
            F.concat_ws(" ", F.lit("wire to"), "counterparty_country"), "HIGH")

all_alerts = (a1.unionByName(a2).unionByName(a3).unionByName(a4)
              .withColumn("status", F.lit("OPEN"))
              .withColumn("as_of_date", F.lit(BUSINESS_DATE).cast("date")))

all_alerts.write.mode("overwrite").option("overwriteSchema", "true") \
          .saveAsTable(f"{CATALOG}.gold.aml_alerts")

print("total alerts:", all_alerts.count(), "(expected 5 + 4 + 3 + 6 = 18)")
display(all_alerts.groupBy("alert_type", "severity").count())

# COMMAND ----------

# Cell 15: columns of the live card transactions
print(silver("card_txn").columns)
display(silver("card_txn").limit(5))

# COMMAND ----------

# Cell 16: FRAUD 1 - swipes on expired cards
txn   = silver("card_txn")
cards = silver("cards").select("card_id", "expiry_date", "daily_limit")

expired = (txn.join(cards, "card_id")
              .filter(F.col("txn_date") > F.col("expiry_date"))
              .select("txn_id", "card_id", "card_number_masked", "event_time",
                      "merchant_name", "amount_usd", "expiry_date")
              .withColumn("alert_type", F.lit("EXPIRED_CARD")))

expired.write.mode("overwrite").option("overwriteSchema", "true") \
       .saveAsTable(f"{CATALOG}.gold.fraud_expired_card")

check("fraud_expired_card_txns", expired.count())
display(expired.limit(10))

# COMMAND ----------

# Cell 17: FRAUD 2 - card spent more than its daily limit
daily = (txn.groupBy("card_id", "txn_date")
            .agg(F.sum("amount_usd").alias("spent_today"),
                 F.count("*").alias("num_swipes"))
            .join(cards, "card_id")
            .filter(F.col("spent_today") > F.col("daily_limit"))
            .withColumn("over_by", F.col("spent_today") - F.col("daily_limit"))
            .select("card_id", "txn_date", "num_swipes", "spent_today",
                    "daily_limit", "over_by")
            .withColumn("alert_type", F.lit("OVER_LIMIT")))

daily.write.mode("overwrite").option("overwriteSchema", "true") \
     .saveAsTable(f"{CATALOG}.gold.fraud_over_limit")

ids = sorted(r.card_id for r in daily.select("card_id").distinct().collect())
check("fraud_over_limit_cards", json.dumps(ids))
display(daily.orderBy(F.desc("over_by")))

# COMMAND ----------

# Cell 18: FRAUD 3 - card testing (many tiny swipes)
testing = (txn.filter(F.col("amount_usd") <= 2)
              .groupBy("card_id")
              .agg(F.count("*").alias("tiny_swipes"),
                   F.round(F.sum("amount_usd"), 2).alias("tiny_total"),
                   F.min("event_time").alias("first_swipe"),
                   F.max("event_time").alias("last_swipe"))
              .filter(F.col("tiny_swipes") >= 5)
              .withColumn("alert_type", F.lit("CARD_TESTING")))

testing.write.mode("overwrite").option("overwriteSchema", "true") \
       .saveAsTable(f"{CATALOG}.gold.fraud_card_testing")

ids = sorted(r.card_id for r in testing.collect())
check("fraud_card_testing_cards", json.dumps(ids))
display(testing.orderBy(F.desc("tiny_swipes")))

# COMMAND ----------

# look at one known card-testing card to learn the pattern
display(txn.filter(F.col("card_id") == "K00000610")
           .select("event_time", "merchant_name", "amount_usd", "auth_status", "channel")
           .orderBy("event_time"))

# COMMAND ----------

# Cell 18: FRAUD 3 - card testing (many small swipes within 1 minute)
testing = (txn.filter(F.col("amount_usd") < 5)
              .groupBy("card_id")
              .agg(F.count("*").alias("small_swipes"),
                   F.round(F.sum("amount_usd"), 2).alias("small_total"),
                   F.min("event_time").alias("first_swipe"),
                   F.max("event_time").alias("last_swipe"))
              .withColumn("seconds",
                  F.col("last_swipe").cast("long") - F.col("first_swipe").cast("long"))
              .filter((F.col("small_swipes") >= 5) & (F.col("seconds") <= 60))
              .withColumn("alert_type", F.lit("CARD_TESTING")))

testing.write.mode("overwrite").option("overwriteSchema", "true") \
       .saveAsTable(f"{CATALOG}.gold.fraud_card_testing")

ids = sorted(r.card_id for r in testing.collect())
check("fraud_card_testing_cards", json.dumps(ids))
display(testing)

# COMMAND ----------

# Cell 19: FRAUD 4 - impossible travel (2 countries within 1 hour)
from pyspark.sql.window import Window
w = Window.partitionBy("card_id").orderBy("event_time")

travel = (txn.withColumn("prev_country", F.lag("merchant_country").over(w))
             .withColumn("prev_time", F.lag("event_time").over(w))
             .withColumn("minutes_apart",
                 (F.col("event_time").cast("long") - F.col("prev_time").cast("long")) / 60)
             .filter(F.col("prev_country").isNotNull() &
                     (F.col("merchant_country") != F.col("prev_country")) &
                     (F.col("minutes_apart") <= 60))
             .select("card_id", "txn_id", "prev_country", "merchant_country",
                     "prev_time", "event_time", F.round("minutes_apart", 2).alias("minutes_apart"))
             .withColumn("alert_type", F.lit("IMPOSSIBLE_TRAVEL")))

travel.write.mode("overwrite").option("overwriteSchema", "true") \
      .saveAsTable(f"{CATALOG}.gold.fraud_impossible_travel")

ids = sorted(r.card_id for r in travel.select("card_id").distinct().collect())
check("fraud_impossible_travel_cards", json.dumps(ids))
display(travel)

# COMMAND ----------

# Cell 20: one combined FRAUD alert list for the fraud team
def falert(table, amount, time_col, detail, severity):
    df = spark.table(f"{CATALOG}.gold.{table}")
    amt = F.col(amount) if amount else F.lit(None)
    return df.select(
        F.col("alert_type"),
        F.col("card_id"),
        amt.cast("decimal(18,2)").alias("amount_usd"),
        F.col(time_col).cast("timestamp").alias("alert_time"),
        detail.alias("detail"),
        F.lit(severity).alias("severity"))

f1 = falert("fraud_card_testing", "small_total", "last_swipe",
            F.concat_ws(" ", "small_swipes", F.lit("small swipes in"), "seconds", F.lit("sec")), "CRITICAL")
f2 = falert("fraud_impossible_travel", None, "event_time",
            F.concat_ws(" ", "prev_country", F.lit("->"), "merchant_country",
                        F.lit("in"), "minutes_apart", F.lit("min")), "CRITICAL")
f3 = falert("fraud_expired_card", "amount_usd", "event_time",
            F.concat_ws(" ", F.lit("card expired on"), "expiry_date"), "HIGH")
f4 = falert("fraud_over_limit", "over_by", "txn_date",
            F.concat_ws(" ", F.lit("spent"), "spent_today", F.lit("limit"), "daily_limit"), "MEDIUM")

fraud = (f1.unionByName(f2).unionByName(f3).unionByName(f4)
           .withColumn("status", F.lit("OPEN")))

fraud.write.mode("overwrite").option("overwriteSchema", "true") \
     .saveAsTable(f"{CATALOG}.gold.fraud_alerts")

print("total fraud alerts:", fraud.count(), "(expected 3 + 3 + 47 + 3 = 56)")
print("cards to block:", fraud.filter("severity = 'CRITICAL'").select("card_id").distinct().count())
display(fraud.groupBy("alert_type", "severity").count())


# COMMAND ----------

# Cell 21: STREAMING fraud - card testing detected live
STATE = f"/Volumes/{CATALOG}/ops/pipeline_state"

live = (spark.readStream.table(f"{CATALOG}.silver.card_txn")       # 1. watch new swipes
        .withWatermark("event_time", "10 minutes")                  # 2. allow late swipes
        .filter(F.col("amount_usd") < 5)                            # 3. small swipes only
        .groupBy(F.window("event_time", "1 minute"), "card_id")     # 4. 1-minute boxes per card
        .agg(F.count("*").alias("small_swipes"),
             F.round(F.sum("amount_usd"), 2).alias("small_total"))
        .filter(F.col("small_swipes") >= 5)                         # 5. 5+ in one minute = alert
        .select("card_id",
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "small_swipes", "small_total")
        .withColumn("alert_type", F.lit("CARD_TESTING_LIVE")))

q = (live.writeStream
         .outputMode("complete")
         .option("checkpointLocation", f"{STATE}/gold/fraud_card_testing_live")
         .trigger(availableNow=True)
         .toTable(f"{CATALOG}.gold.fraud_card_testing_live"))
q.awaitTermination()                                                # wait until done

res = spark.table(f"{CATALOG}.gold.fraud_card_testing_live")
ids = sorted(r.card_id for r in res.select("card_id").distinct().collect())
check("fraud_card_testing_cards", json.dumps(ids))
display(res)
# Databricks notebook source
# Cell 1: build the customer dimension - version 1 for everyone
from pyspark.sql import functions as F
CATALOG = "bank_dev"
spark.sql(f"USE CATALOG {CATALOG}")
START = "2026-12-01"

dim = (spark.table(f"{CATALOG}.silver.customers")
       .select("customer_id",
               F.concat_ws(" ", "first_name", "last_name").alias("full_name"),
               "city", "segment", "risk_rating")
       .withColumn("effective_from", F.lit(START).cast("date"))
       .withColumn("effective_to", F.lit("9999-12-31").cast("date"))
       .withColumn("is_current", F.lit(True)))

dim.write.mode("overwrite").option("overwriteSchema", "true") \
   .saveAsTable(f"{CATALOG}.gold.dim_customer")

d = spark.table(f"{CATALOG}.gold.dim_customer")
print("rows:", d.count(), "| current:", d.filter("is_current").count())
display(d.limit(5))

# COMMAND ----------

# Cell 2: the "Dec 2" change file from core banking
CHANGE_DATE = "2026-12-02"

updates = spark.createDataFrame([
    ("C000006", "Fatima Patel", "Miami",    "RETAIL",  "LOW"),     # moved city
    ("C000016", "Wei Smith",    "Houston",  "PREMIUM", "HIGH"),    # risk went up
    ("C000027", "Sofia Kim",    "Denver",   "RETAIL",  "MEDIUM"),  # moved city
    ("C000044", "Noah Smith",   "New York", "PREMIUM", "LOW"),     # NO change
    ("C010001", "Anika Rao",    "Austin",   "RETAIL",  "LOW"),     # brand new
], ["customer_id", "full_name", "city", "segment", "risk_rating"])

updates.createOrReplaceTempView("updates")
display(updates)

# COMMAND ----------

# Cell 3: SCD Type 2 MERGE - close old versions, insert new versions
spark.sql(f"""
MERGE INTO {CATALOG}.gold.dim_customer AS t
USING (
    -- copy 1: every row in the file, matched by customer_id
    SELECT u.customer_id AS merge_key, u.* FROM updates u
    UNION ALL
    -- copy 2: only CHANGED customers, with NULL key so they get inserted
    SELECT NULL AS merge_key, u.* FROM updates u
    JOIN {CATALOG}.gold.dim_customer c
      ON u.customer_id = c.customer_id AND c.is_current = true
    WHERE u.city <> c.city OR u.segment <> c.segment
       OR u.risk_rating <> c.risk_rating OR u.full_name <> c.full_name
) AS s
ON t.customer_id = s.merge_key AND t.is_current = true

-- something changed: close the old version
WHEN MATCHED AND (t.city <> s.city OR t.segment <> s.segment
                  OR t.risk_rating <> s.risk_rating OR t.full_name <> s.full_name) THEN
  UPDATE SET t.is_current = false, t.effective_to = DATE'{CHANGE_DATE}'

-- new customer OR new version of a changed customer: insert
WHEN NOT MATCHED THEN
  INSERT (customer_id, full_name, city, segment, risk_rating,
          effective_from, effective_to, is_current)
  VALUES (s.customer_id, s.full_name, s.city, s.segment, s.risk_rating,
          DATE'{CHANGE_DATE}', DATE'9999-12-31', true)
""")

d = spark.table(f"{CATALOG}.gold.dim_customer")
print("total rows:", d.count(), "(expected 10000 + 3 changed + 1 new = 10004)")
print("current   :", d.filter("is_current").count(), "(expected 10001)")
print("closed    :", d.filter("NOT is_current").count(), "(expected 3)")

# COMMAND ----------

# Cell 4: look at the history of our 5 customers
display(spark.sql(f"""
  SELECT customer_id, full_name, city, risk_rating,
         effective_from, effective_to, is_current
  FROM {CATALOG}.gold.dim_customer
  WHERE customer_id IN ('C000006','C000016','C000027','C000044','C010001')
  ORDER BY customer_id, effective_from
"""))

# point-in-time question: where did Fatima live on Dec 1?
print(spark.sql(f"""
  SELECT city FROM {CATALOG}.gold.dim_customer
  WHERE customer_id = 'C000006'
    AND DATE'2026-12-01' >= effective_from
    AND DATE'2026-12-01' <  effective_to
""").first()["city"], "<- Fatima's city on Dec 1")
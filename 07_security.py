# Databricks notebook source
# Cell 1: a SECURE view of Customer 360 - names hidden unless you're allowed
CATALOG = "bank_dev"
spark.sql(f"USE CATALOG {CATALOG}")

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.gold.v_customer_360_secure AS
SELECT
  customer_id,
  CASE WHEN is_account_group_member('bank_pii_readers')
       THEN full_name                                   -- allowed: real name
       ELSE concat(left(full_name, 1), '*****')         -- not allowed: O*****
  END AS full_name,
  city, segment, risk_rating,
  num_accounts, total_balance_usd, num_loans, worst_dpd, has_bad_loan
FROM {CATALOG}.gold.customer_360
""")

allowed = spark.sql("SELECT is_account_group_member('bank_pii_readers') AS x").first()["x"]
print("Am I in bank_pii_readers?", allowed)
display(spark.table(f"{CATALOG}.gold.v_customer_360_secure").limit(5))

# COMMAND ----------

# Cell 2: analysts can read the SAFE view - not the raw table
spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `account users`")
spark.sql(f"GRANT USE SCHEMA  ON SCHEMA  {CATALOG}.gold TO `account users`")
spark.sql(f"GRANT SELECT      ON TABLE   {CATALOG}.gold.v_customer_360_secure TO `account users`")

display(spark.sql(f"SHOW GRANTS ON TABLE {CATALOG}.gold.v_customer_360_secure"))
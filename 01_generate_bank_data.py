# Databricks notebook source
# ===== Settings for the fake bank =====
CATALOG = "bank_dev"
LANDING = f"/Volumes/{CATALOG}/landing"

BUSINESS_DATE = "2026-12-01"     # the banking day this data belongs to
N_CUSTOMERS = 10000               # start small, grow later

print("Landing folder:", LANDING)
print("Business date :", BUSINESS_DATE)
print("Customers     :", N_CUSTOMERS)

# COMMAND ----------

import random
from datetime import date, timedelta
import pandas as pd

random.seed(42)   # same "random" data every run, so results can be checked

FIRST    = ["Aarav","Priya","James","Maria","Wei","Fatima","Liam","Sofia","Noah","Ananya","Omar","Emma"]
LAST     = ["Sharma","Patel","Smith","Garcia","Chen","Khan","Brown","Rossi","Kim","Reddy","Lopez","Taylor"]
CITIES   = ["New York","Chicago","Dallas","Houston","Atlanta","Seattle","Boston","Miami"]
SEGMENTS = ["RETAIL"]*7 + ["PREMIUM"]*2 + ["BUSINESS"]   # 70% / 20% / 10%
RISK     = ["LOW"]*7 + ["MEDIUM"]*2 + ["HIGH"]           # 70% / 20% / 10%

customers = []
for i in range(1, N_CUSTOMERS + 1):
    dob = date(1950, 1, 1) + timedelta(days=random.randint(0, 365 * 55))
    joined = date(2015, 1, 1) + timedelta(days=random.randint(0, 3600))
    customers.append({
        "customer_id":    f"C{i:06d}",
        "first_name":     random.choice(FIRST),
        "last_name":      random.choice(LAST),
        "date_of_birth":  dob.isoformat(),
        "city":           random.choice(CITIES),
        "segment":        random.choice(SEGMENTS),
        "risk_rating":    random.choice(RISK),
        "onboarded_date": joined.isoformat(),
    })

df_customers = pd.DataFrame(customers)
print("Customers created:", len(df_customers))
display(df_customers.head(10))

# COMMAND ----------

# ===== Make the customer data messy, like real source systems =====
answer_key = {}   # what the pipeline should find later

# 1) Missing date of birth (1%)
idx = df_customers.sample(frac=0.01, random_state=1).index
df_customers.loc[idx, "date_of_birth"] = None
answer_key["customers_missing_dob"] = len(idx)

# 2) Badly formatted city (2%): lowercase + extra spaces
idx = df_customers.sample(frac=0.02, random_state=2).index
df_customers.loc[idx, "city"] = "  " + df_customers.loc[idx, "city"].str.lower() + " "
answer_key["customers_bad_city_format"] = len(idx)

# 3) Duplicate rows (0.5%): the same customer sent twice
dups = df_customers.sample(frac=0.005, random_state=3)
df_customers = pd.concat([df_customers, dups], ignore_index=True)
answer_key["customers_duplicate_rows"] = len(dups)

answer_key["customers_unique"] = N_CUSTOMERS

print("Rows in the file (with duplicates):", len(df_customers))
print("--- Answer key ---")
for k, v in answer_key.items():
    print(f"{k:28s}: {v}")

# COMMAND ----------

import os

# ===== Write the customers file like the Core Banking System (CBS) does =====
folder = f"{LANDING}/cbs/customers"
os.makedirs(folder, exist_ok=True)

file_date = BUSINESS_DATE.replace("-", "")            # 2026-12-01 -> 20261201
path = f"{folder}/cbs_customers_{file_date}.csv"

# Build the whole file in memory first: header + data rows + trailer
csv_text = df_customers.to_csv(index=False)
trailer  = f"TRAILER|business_date={BUSINESS_DATE}|record_count={len(df_customers)}\n"

# Write it in ONE go (cloud storage can't add to the end of a file)
with open(path, "w") as f:
    f.write(csv_text + trailer)

answer_key["customers_file_rows"] = len(df_customers)

# Check the file: show the first 2 lines and the last line
with open(path) as f:
    lines = f.readlines()
print("Written    :", path)
print("Total lines:", len(lines), "(1 header + data rows + 1 trailer)")
print("Line 1     :", lines[0].strip())
print("Line 2     :", lines[1].strip())
print("Last line  :", lines[-1].strip())

# COMMAND ----------

# ===== Accounts (from the Core Banking System) =====
ACCOUNT_TYPES = ["CHECKING"]*5 + ["SAVINGS"]*4 + ["FIXED_DEPOSIT"]          # 50% / 40% / 10%
BALANCE_RANGE = {"RETAIL": (100, 20000), "PREMIUM": (20000, 250000), "BUSINESS": (5000, 500000)}
biz_date = date.fromisoformat(BUSINESS_DATE)

unique_customers = df_customers.drop_duplicates("customer_id")   # one row per real customer

accounts = []
n = 0
for c in unique_customers.itertuples():
    for _ in range(random.choice([1, 1, 2, 2, 3])):              # 1–3 accounts per customer
        n += 1
        low, high = BALANCE_RANGE[c.segment]
        opened = date.fromisoformat(c.onboarded_date) + timedelta(days=random.randint(0, 900))
        accounts.append({
            "account_id":      f"A{n:08d}",
            "customer_id":     c.customer_id,
            "account_type":    random.choice(ACCOUNT_TYPES),
            "currency":        "USD",
            "opened_date":     min(opened, biz_date).isoformat(),   # can't open in the future
            "status":          "CLOSED" if random.random() < 0.03 else "OPEN",
            "opening_balance": round(random.uniform(low, high), 2),
        })
df_accounts = pd.DataFrame(accounts)

# ----- Make it messy -----
# 1) Orphan accounts: customer_id that does not exist (0.3%)
idx = df_accounts.sample(frac=0.003, random_state=4).index
df_accounts.loc[idx, "customer_id"] = [f"C9{random.randint(10000, 99999)}" for _ in idx]
answer_key["accounts_orphan"] = len(idx)

# 2) Unknown account type code (0.2%)
idx = df_accounts.sample(frac=0.002, random_state=5).index
df_accounts.loc[idx, "account_type"] = "CHK"
answer_key["accounts_bad_type"] = len(idx)

answer_key["accounts_rows"]   = len(df_accounts)
answer_key["accounts_closed"] = int((df_accounts["status"] == "CLOSED").sum())

# ----- Write the file + trailer with BOTH control totals -----
folder = f"{LANDING}/cbs/accounts"
os.makedirs(folder, exist_ok=True)
path = f"{folder}/cbs_accounts_{file_date}.csv"

total_balance = round(df_accounts["opening_balance"].sum(), 2)
trailer = (f"TRAILER|business_date={BUSINESS_DATE}|record_count={len(df_accounts)}"
           f"|total_balance={total_balance:.2f}\n")
with open(path, "w") as f:
    f.write(df_accounts.to_csv(index=False) + trailer)
answer_key["accounts_total_balance"] = total_balance

print("Written:", path)
print("Trailer:", trailer.strip())
print("--- Answer key (accounts) ---")
for k, v in answer_key.items():
    if k.startswith("accounts"):
        print(f"{k:28s}: {v}")
display(df_accounts.head(10))

# COMMAND ----------

# ===== Cards (from the Card Management System) =====
checking = df_accounts[df_accounts["account_type"].isin(["CHECKING", "CHK"])]   # debit cards go on checking accounts

cards = []
n = 0
for a in checking.itertuples():
    if random.random() < 0.85:                       # 85% of checking accounts have a card
        n += 1
        network = random.choice(["VISA", "VISA", "MASTERCARD"])
        prefix  = "4000" if network == "VISA" else "5100"          # test card number prefixes
        expiry  = biz_date + timedelta(days=random.randint(30, 365 * 4))
        cards.append({
            "card_id":     f"K{n:08d}",
            "account_id":  a.account_id,
            "card_number": prefix + "".join(str(random.randint(0, 9)) for _ in range(12)),
            "network":     network,
            "card_type":   "DEBIT",
            "expiry_date": expiry.isoformat(),
            "status":      "BLOCKED" if random.random() < 0.02 else "ACTIVE",
            "daily_limit": random.choice([1000, 2500, 5000]),
        })
df_cards = pd.DataFrame(cards)

# ----- Make it messy -----
# 1) Expired card but still ACTIVE (0.5%)
idx = df_cards[df_cards["status"] == "ACTIVE"].sample(frac=0.005, random_state=6).index
df_cards.loc[idx, "expiry_date"] = (biz_date - timedelta(days=60)).isoformat()
answer_key["cards_expired_but_active"] = len(idx)

# 2) Cards on CLOSED accounts (happens naturally, we just count them)
closed_ids = set(df_accounts.loc[df_accounts["status"] == "CLOSED", "account_id"])
answer_key["cards_on_closed_accounts"] = int(df_cards["account_id"].isin(closed_ids).sum())

answer_key["cards_rows"] = len(df_cards)

# ----- Write the file + trailer -----
folder = f"{LANDING}/cards/card_master"
os.makedirs(folder, exist_ok=True)
path = f"{folder}/cards_master_{file_date}.csv"
trailer = f"TRAILER|business_date={BUSINESS_DATE}|record_count={len(df_cards)}\n"
with open(path, "w") as f:
    f.write(df_cards.to_csv(index=False) + trailer)

print("Written:", path)
print("Trailer:", trailer.strip())
print("--- Answer key (cards) ---")
for k, v in answer_key.items():
    if k.startswith("cards"):
        print(f"{k:28s}: {v}")
display(df_cards.head(10))

# COMMAND ----------

# ===== Loans + loan payments (from the Loan Servicing System) =====
LOAN_TYPES = {                 # type: (min amount, max amount, interest rate %, term in months)
    "PERSONAL": (2000,   40000,  11.5, 36),
    "AUTO":     (8000,   60000,   7.0, 60),
    "MORTGAGE": (100000, 600000,  6.5, 360),
    "BUSINESS": (20000,  300000,  9.0, 84),
}

# Borrowers: 30% of real customers, using one of their OPEN accounts
valid = df_accounts[(df_accounts["status"] == "OPEN") &
                    (df_accounts["customer_id"].isin(unique_customers["customer_id"]))]
borrowers = valid.drop_duplicates("customer_id").sample(frac=0.30, random_state=7)

loans, payments = [], []
delinquency = {"1-30": 0, "31-60": 0, "61-90": 0, "90+": 0}
pay_no = 0

for n, a in enumerate(borrowers.itertuples(), start=1):
    ltype = random.choice(["PERSONAL"]*4 + ["AUTO"]*3 + ["MORTGAGE"]*2 + ["BUSINESS"])
    lo, hi, rate, term = LOAN_TYPES[ltype]
    principal = round(random.uniform(lo, hi), -2)                   # round to nearest 100
    r = rate / 100 / 12
    emi = round(principal * r / (1 - (1 + r) ** -term), 2)          # monthly payment (EMI formula)
    start = (pd.Timestamp(biz_date) - pd.DateOffset(months=random.randint(2, 36))).date()
    loan_id = f"L{n:07d}"

    loans.append({"loan_id": loan_id, "customer_id": a.customer_id, "account_id": a.account_id,
                  "loan_type": ltype, "principal": principal, "interest_rate": rate,
                  "term_months": term, "start_date": start.isoformat(), "monthly_payment": emi})

    # Monthly due dates from start until the business date
    dues, k = [], 1
    while True:
        due = (pd.Timestamp(start) + pd.DateOffset(months=k)).date()
        if due >= biz_date or k > term:
            break
        dues.append(due)
        k += 1

    # ~5% of loans stop paying: the last 1–6 installments are missed
    missed = min(random.choice([1, 2, 3, 4, 6]), len(dues)) if random.random() < 0.05 else 0

    for i, due in enumerate(dues):
        pay_no += 1
        is_missed = i >= len(dues) - missed
        paid = None if is_missed else min(due + timedelta(days=random.choice([0, 0, 0, 1, 3])),
                                          biz_date - timedelta(days=1))
        payments.append({"payment_id": f"P{pay_no:08d}", "loan_id": loan_id, "installment_no": i + 1,
                         "due_date": due.isoformat(), "amount_due": emi,
                         "amount_paid": 0.0 if is_missed else emi,
                         "paid_date": paid.isoformat() if paid else None})

    # Answer key: which DPD bucket should this loan land in?
    if missed:
        dpd = (biz_date - dues[len(dues) - missed]).days        # days since oldest unpaid due date
        bucket = "1-30" if dpd <= 30 else "31-60" if dpd <= 60 else "61-90" if dpd <= 90 else "90+"
        delinquency[bucket] += 1

df_loans = pd.DataFrame(loans)
df_payments = pd.DataFrame(payments)

# ----- Make it messy -----
idx = df_loans.sample(frac=0.005, random_state=8).index
df_loans.loc[idx, "interest_rate"] = None
answer_key["loans_missing_rate"] = len(idx)

dups = df_payments.sample(frac=0.002, random_state=9)
df_payments = pd.concat([df_payments, dups], ignore_index=True)
answer_key["loan_payments_duplicates"] = len(dups)

answer_key["loans_rows"] = len(df_loans)
answer_key["loan_payments_rows"] = len(df_payments)
for b, cnt in delinquency.items():
    answer_key[f"loans_dpd_{b}"] = cnt

# ----- Write both files + trailers -----
for name, df, extra in [
    ("loans", df_loans, ""),
    ("loan_payments", df_payments, f"|total_amount_paid={round(df_payments['amount_paid'].sum(), 2):.2f}"),
]:
    folder = f"{LANDING}/los/{name}"
    os.makedirs(folder, exist_ok=True)
    path = f"{folder}/los_{name}_{file_date}.csv"
    trailer = f"TRAILER|business_date={BUSINESS_DATE}|record_count={len(df)}{extra}\n"
    with open(path, "w") as f:
        f.write(df.to_csv(index=False) + trailer)
    print("Written:", path)
    print("Trailer:", trailer.strip())

print("--- Answer key (loans) ---")
for k, v in answer_key.items():
    if k.startswith("loan"):
        print(f"{k:28s}: {v}")
display(df_loans.head(5))
display(df_payments.head(5))

# COMMAND ----------

# ===== External feeds: sanctions watch list + FX rates =====

# --- 1) Sanctions watch list (like the OFAC list banks must screen against) ---
WL_FIRST  = ["Viktor","Dmitri","Hassan","Elena","Ivan","Karim","Yusuf","Olga","Boris","Leila"]
WL_LAST   = ["Petrov","Volkov","Haddad","Ivanova","Morozov","Nasser","Sokolov","Rahimi","Orlov","Farouk"]
COUNTRIES = ["RU","IR","KP","SY","VE","BY","CU"]

watch = []
for i in range(1, 201):                                   # 200 people who are NOT our customers
    dob = date(1950, 1, 1) + timedelta(days=random.randint(0, 365 * 50))
    watch.append({"list_id":       f"WL{i:05d}",
                  "full_name":     f"{random.choice(WL_FIRST)} {random.choice(WL_LAST)}",
                  "date_of_birth": dob.isoformat(),
                  "country":       random.choice(COUNTRIES),
                  "program":       "SANCTIONS",
                  "listed_date":   (biz_date - timedelta(days=random.randint(30, 3000))).isoformat()})

# Plant 5 REAL customers on the list (same name + date of birth) -> AML must catch them
planted = unique_customers[unique_customers["date_of_birth"].notna()].sample(5, random_state=10)
for j, c in enumerate(planted.itertuples(), start=1):
    watch.append({"list_id":       f"WL9{j:04d}",
                  "full_name":     f"{c.first_name} {c.last_name}",
                  "date_of_birth": c.date_of_birth,
                  "country":       random.choice(COUNTRIES),
                  "program":       "SANCTIONS",
                  "listed_date":   (biz_date - timedelta(days=random.randint(1, 60))).isoformat()})
df_watch = pd.DataFrame(watch)

answer_key["sanctions_list_rows"]        = len(df_watch)
answer_key["aml_sanctions_hits"]         = len(planted)
answer_key["aml_sanctions_customer_ids"] = sorted(planted["customer_id"].tolist())

# --- 2) FX rates: how many USD one unit of each currency is worth (made-up but realistic) ---
FX = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "CAD": 0.73, "MXN": 0.058,
      "INR": 0.012, "JPY": 0.0067, "AED": 0.272}
df_fx = pd.DataFrame([{"business_date": BUSINESS_DATE, "currency": c, "rate_to_usd": r}
                      for c, r in FX.items()])
answer_key["fx_currencies"] = len(df_fx)

# --- Write both files + trailers ---
for name, df in [("sanctions", df_watch), ("fx_rates", df_fx)]:
    folder = f"{LANDING}/ext/{name}"
    os.makedirs(folder, exist_ok=True)
    path = f"{folder}/ext_{name}_{file_date}.csv"
    trailer = f"TRAILER|business_date={BUSINESS_DATE}|record_count={len(df)}\n"
    with open(path, "w") as f:
        f.write(df.to_csv(index=False) + trailer)
    print("Written:", path)

print("--- Answer key (external) ---")
for k in ["sanctions_list_rows", "aml_sanctions_hits", "aml_sanctions_customer_ids", "fx_currencies"]:
    print(f"{k:28s}: {answer_key[k]}")
display(df_watch.tail(6))     # last rows = the planted customers
display(df_fx)

# COMMAND ----------

import json

# ===== Transfers (from the Payments Hub): last 30 days, with hidden AML patterns =====
DAYS = 30
start_day = biz_date - timedelta(days=DAYS - 1)
open_acc = valid["account_id"].tolist()                    # OPEN accounts of real customers

transfers = []
def add(day, frm, to, ttype, amount, country="US", channel=None, hour=None):
    h = hour if hour is not None else random.randint(0, 23)
    transfers.append({
        "transfer_id":          f"T{len(transfers) + 1:09d}",
        "txn_time":             f"{day.isoformat()}T{h:02d}:{random.randint(0,59):02d}:{random.randint(0,59):02d}Z",
        "from_account_id":      frm,
        "to_account_id":        to,
        "transfer_type":        ttype,
        "amount":               round(amount, 2),
        "currency":             "USD",
        "counterparty_country": country,
        "channel":              channel or random.choice(["MOBILE", "ONLINE", "BRANCH"]),
    })

def ext_acc():                                             # an account at another bank
    return f"EXT{random.randint(100000, 999999)}"

# ----- 1) Normal daily activity: ~3,300 transfers per day -----
for d in range(DAYS):
    day = start_day + timedelta(days=d)
    for _ in range(3300):
        a, r = random.choice(open_acc), random.random()
        if r < 0.55:
            add(day, a, random.choice(open_acc), "INTERNAL", random.uniform(10, 5000))
        elif r < 0.85:
            add(day, a, ext_acc(), "ACH", random.uniform(20, 8000))
        elif r < 0.97:
            add(day, None, a, "CASH_DEPOSIT", random.uniform(20, 3000), channel="BRANCH")
        else:
            add(day, a, ext_acc(), "WIRE", random.uniform(500, 20000),
                country=random.choice(["GB", "DE", "IN", "MX", "CA"]))
n_normal = len(transfers)

# ----- 2) Hidden AML patterns -----
picked = random.sample(open_acc, 4 + 9 + 6)
struct_acc, loop_acc, wire_acc = picked[:4], picked[4:13], picked[13:]

for a in struct_acc:                                       # structuring: cash just under $10,000
    first = biz_date - timedelta(days=random.randint(7, 20))
    for _ in range(random.randint(5, 8)):
        add(first + timedelta(days=random.randint(0, 6)), None, a, "CASH_DEPOSIT",
            random.uniform(9000, 9950), channel="BRANCH")

for i in range(3):                                         # circular flow: A -> B -> C -> A
    A, B, C = loop_acc[i * 3:(i + 1) * 3]
    day = biz_date - timedelta(days=random.randint(1, 25))
    amt = random.uniform(40000, 90000)
    add(day, A, B, "INTERNAL", amt,        hour=9)
    add(day, B, C, "INTERNAL", amt * 0.98, hour=11)
    add(day, C, A, "INTERNAL", amt * 0.96, hour=13)

for a in wire_acc:                                         # big wires to high-risk countries
    add(biz_date - timedelta(days=random.randint(0, 20)), a, ext_acc(), "WIRE",
        random.uniform(50000, 250000), country=random.choice(["IR", "KP", "SY", "RU", "VE"]))

answer_key["aml_structuring_accounts"] = sorted(struct_acc)
answer_key["aml_circular_loops"]       = 3
answer_key["aml_loop_accounts"]        = sorted(loop_acc)
answer_key["aml_high_risk_wires"]      = len(wire_acc)

# ----- 3) Make it messy (only normal rows, so the AML answer key stays exact) -----
df_transfers = pd.DataFrame(transfers)
normal = df_transfers.iloc[:n_normal]

idx = normal.sample(frac=0.002, random_state=11).index
df_transfers.loc[idx, "amount"] = [random.choice([0.0, -abs(x)]) for x in df_transfers.loc[idx, "amount"]]
answer_key["transfers_bad_amount"] = len(idx)

dups = normal.sample(frac=0.003, random_state=12)
df_transfers = pd.concat([df_transfers, dups], ignore_index=True)
answer_key["transfers_duplicates"] = len(dups)
answer_key["transfers_rows"]       = len(df_transfers)

# ----- 4) Write one JSON-lines file + one control file per day -----
folder, ctl_folder = f"{LANDING}/pay/transfers", f"{LANDING}/pay/transfers_control"
os.makedirs(folder, exist_ok=True)
os.makedirs(ctl_folder, exist_ok=True)

df_transfers["day"] = df_transfers["txn_time"].str[:10]
for day, part in df_transfers.groupby("day"):
    d = day.replace("-", "")
    part = part.drop(columns="day").sort_values("txn_time")
    with open(f"{folder}/pay_transfers_{d}.json", "w") as f:
        f.write(part.to_json(orient="records", lines=True))
    with open(f"{ctl_folder}/pay_transfers_{d}.ctl", "w") as f:
        f.write(json.dumps({"business_date": day, "record_count": len(part),
                            "total_amount": round(float(part["amount"].sum()), 2)}))
df_transfers = df_transfers.drop(columns="day")
answer_key["transfers_files"] = df_transfers["txn_time"].str[:10].nunique()

print("Files written:", answer_key["transfers_files"], "days ->", folder)
print("--- Answer key (transfers + AML) ---")
for k, v in answer_key.items():
    if k.startswith("transfers") or k.startswith("aml"):
        print(f"{k:28s}: {v}")
display(df_transfers["transfer_type"].value_counts().reset_index())

# COMMAND ----------

# ===== Save the answer key as a table (expected results for testing) =====
rows = [(k, json.dumps(v) if isinstance(v, list) else str(v)) for k, v in answer_key.items()]
df_key = spark.createDataFrame(rows, "check_name STRING, expected_value STRING")
df_key.write.mode("overwrite").saveAsTable(f"{CATALOG}.ops.test_expected_results")
print(f"Saved {len(rows)} expected results -> {CATALOG}.ops.test_expected_results\n")

# ===== What landed in the landing zone? =====
print("=== Landing zone inventory ===")
for src in ["cbs", "cards", "los", "ext", "pay"]:
    for root, dirs, files in os.walk(f"{LANDING}/{src}"):
        if files:
            print(f"{root.replace(LANDING, ''):28s} {len(files):3d} file(s)")

display(df_key)
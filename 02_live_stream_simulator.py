# Databricks notebook source
import os, json, time, random
from datetime import datetime, timedelta, timezone
import pandas as pd

CATALOG = "bank_dev"
LANDING = f"/Volumes/{CATALOG}/landing"
OUT     = f"{LANDING}/cards/card_txn"
os.makedirs(OUT, exist_ok=True)

N_BATCHES     = 60      # 60 batches x 5 seconds = about 5 minutes of live data
SLEEP_SECONDS = 5
TXN_PER_BATCH = 200     # about 40 card payments per second

random.seed(7)

# Read yesterday's card master file (skip the TRAILER line at the end)
df_cards = pd.read_csv(f"{LANDING}/cards/card_master/cards_master_20261201.csv",
                       skipfooter=1, engine="python", dtype=str)
df_cards["daily_limit"] = df_cards["daily_limit"].astype(int)
active = df_cards[df_cards["status"] == "ACTIVE"].reset_index(drop=True)

today       = datetime.now(timezone.utc).date().isoformat()
expired_ids = set(active.loc[active["expiry_date"] < today, "card_id"])
limits      = dict(zip(active["card_id"], active["daily_limit"]))
pan         = dict(zip(active["card_id"], active["card_number"]))

# Pick the fraud-trap cards (never expired ones, so each trap is clean)
pool         = active[~active["card_id"].isin(expired_ids)]
traveler     = set(pool.sample(50, random_state=1)["card_id"])        # people abroad in the UK (normal)
rest         = pool[~pool["card_id"].isin(traveler)]
trap_testing = rest.sample(3, random_state=2)["card_id"].tolist()
trap_travel  = rest[~rest["card_id"].isin(trap_testing)].sample(3, random_state=3)["card_id"].tolist()
trap_limit   = rest[(rest["daily_limit"] == 1000) &
                    ~rest["card_id"].isin(trap_testing + trap_travel)].sample(3, random_state=4)["card_id"].tolist()
trap_ids     = set(trap_testing + trap_travel + trap_limit)
normal_cards = active.loc[~active["card_id"].isin(trap_ids), "card_id"].tolist()

print("Active cards        :", len(active))
print("Expired but active  :", len(expired_ids))
print("Traveler cards (UK) :", len(traveler))
print("Trap cards          :", sorted(trap_ids))

# COMMAND ----------

# ===== The live card stream: a new file every 5 seconds =====
MCC = {   # merchant category code: (category, merchants, min amount, max amount)
    "5411": ("GROCERY",     ["FreshMart", "GreenGrocer", "DailyFoods"], 5.01, 120),
    "5812": ("RESTAURANT",  ["Spice Hub", "Burger Barn", "Cafe Roma"],  8.00, 80),
    "5541": ("FUEL",        ["QuickFuel", "GasGo"],                      20.0, 90),
    "5999": ("RETAIL",      ["ShopRite", "MegaStore"],                   5.01, 150),
    "4111": ("TRANSIT",     ["Metro Transit"],                           5.01, 15),
    "6011": ("ATM",         ["Bank ATM"],                                20.0, 200),
    "5732": ("ELECTRONICS", ["TechWorld Online"],                        50.0, 400),   # used only by traps
}
NORMAL_MCC = ["5411", "5812", "5541", "5999", "4111", "6011"]
FX_TO_USD  = {"USD": 1.0, "GBP": 1.27, "INR": 0.012}

for f in os.listdir(OUT):            # fresh test run: clear old stream files
    os.remove(f"{OUT}/{f}")

spend, txn_no = {}, 0                # spend = USD spent per card during this run

def txn(card, country, currency, mcc, amount, channel=None, status="APPROVED"):
    global txn_no
    txn_no += 1
    category, names, _, _ = MCC[mcc]
    now = datetime.now(timezone.utc) - timedelta(seconds=random.uniform(0, SLEEP_SECONDS))
    return {
        "txn_id":           f"X{txn_no:09d}",
        "event_time":       now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "card_id":          card,
        "card_number":      pan[card],
        "merchant_name":    random.choice(names),
        "mcc":              mcc,
        "merchant_country": country,
        "amount":           round(amount, 2),
        "currency":         currency,
        "channel":          "ATM" if mcc == "6011" else (channel or random.choice(["POS", "CONTACTLESS", "ONLINE"])),
        "auth_status":      status,
    }

def normal_txn():
    for _ in range(10):                          # find a card still under 50% of its daily limit
        card = random.choice(normal_cards)
        country, cur = ("GB", "GBP") if card in traveler else ("US", "USD")
        mcc = random.choice(NORMAL_MCC)
        amt = random.uniform(MCC[mcc][2], MCC[mcc][3])
        usd = amt * FX_TO_USD[cur]
        if spend.get(card, 0) + usd <= 0.5 * limits[card]:
            spend[card] = spend.get(card, 0) + usd
            return txn(card, country, cur, mcc, amt,
                       status="DECLINED" if random.random() < 0.02 else "APPROVED")
    return None

total_rows = dup_rows = expired_txns = 0
print(f"Streaming {N_BATCHES} batches, one every {SLEEP_SECONDS}s -> {OUT}\n")

for b in range(1, N_BATCHES + 1):
    normal = [r for r in (normal_txn() for _ in range(TXN_PER_BATCH)) if r]
    expired_txns += sum(r["card_id"] in expired_ids for r in normal)
    traps, note = [], ""

    if b == 10:                                  # 🧪 card testing: tiny amounts, seconds apart
        for c in trap_testing:
            traps += [txn(c, "US", "USD", "5999", random.uniform(0.50, 4.99), "ONLINE",
                          random.choice(["APPROVED", "DECLINED"])) for _ in range(6)]
        note = "🚨 card testing"
    if b == 20:                                  # ✈️ impossible travel, leg 1: USA
        traps += [txn(c, "US", "USD", "5812", random.uniform(15, 60)) for c in trap_travel]
        note = "🚨 travel leg 1 (USA)"
    if b == 30:                                  # ✈️ impossible travel, leg 2: India, minutes later
        traps += [txn(c, "IN", "INR", "5411", random.uniform(2000, 8000)) for c in trap_travel]
        note = "🚨 travel leg 2 (India)"
    if b in (40, 41, 42):                        # 💸 over the daily limit: 3 x $450 on a $1,000 card
        traps += [txn(c, "US", "USD", "5732", 450.00, "ONLINE") for c in trap_limit]
        note = "🚨 over daily limit"

    dups  = random.sample(normal, k=max(1, len(normal) // 200))   # ~0.5% sent twice
    batch = normal + traps + dups
    random.shuffle(batch)

    fname = f"{OUT}/card_txn_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}_b{b:03d}.json"
    with open(fname, "w") as f:
        f.write("\n".join(json.dumps(r) for r in batch) + "\n")

    total_rows += len(batch)
    dup_rows   += len(dups)
    print(f"batch {b:02d}/{N_BATCHES} | {len(batch):3d} payments | total {total_rows:6,d} {note}")
    if b < N_BATCHES:
        time.sleep(SLEEP_SECONDS)

# ===== Save the answer key for the live stream =====
ak = {
    "card_txn_rows":                 total_rows,
    "card_txn_duplicates":           dup_rows,
    "card_txn_files":                N_BATCHES,
    "fraud_card_testing_cards":      sorted(trap_testing),
    "fraud_impossible_travel_cards": sorted(trap_travel),
    "fraud_over_limit_cards":        sorted(trap_limit),
    "fraud_expired_card_txns":       expired_txns,
}
spark.sql(f"DELETE FROM {CATALOG}.ops.test_expected_results "
          f"WHERE check_name LIKE 'card_txn%' OR check_name LIKE 'fraud%'")
rows = [(k, json.dumps(v) if isinstance(v, list) else str(v)) for k, v in ak.items()]
spark.createDataFrame(rows, "check_name STRING, expected_value STRING") \
     .write.mode("append").saveAsTable(f"{CATALOG}.ops.test_expected_results")

print("\n--- Answer key (live stream) ---")
for k, v in ak.items():
    print(f"{k:32s}: {v}")
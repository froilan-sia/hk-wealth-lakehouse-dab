# Databricks notebook source
import json, random, uuid
from datetime import datetime, timedelta

CATALOG = "hk_wealth_prod"
BASE_PATH = f"/Volumes/{CATALOG}/landing/raw_feeds"
dbutils.fs.mkdirs(f"{BASE_PATH}/clients")
dbutils.fs.mkdirs(f"{BASE_PATH}/trades")

# 1. Generate Client Master with HKID PII
districts = ["Central", "Kowloon", "Eastern", "Wan Chai"]
risk_tiers = ["Conservative", "Balanced", "Growth", "Aggressive"]
clients = []
for i in range(1, 51):
    clients.append({
        "client_id": f"HKC-{1000+i}",
        "full_name": f"Client_{i}_Chan",
        "hkid_number": f"A{random.randint(100000,999999)}({random.randint(0,9)})",
        "district": random.choice(districts),
        "risk_profile": random.choice(risk_tiers),
        "rm_id": f"RM-0{random.randint(1,5)}",
        "updated_at": datetime.utcnow().isoformat()
    })

client_csv = "client_id,full_name,hkid_number,district,risk_profile,rm_id,updated_at\n" + "\n".join(
    [",".join(map(str, c.values())) for c in clients]
)
dbutils.fs.put(f"{BASE_PATH}/clients/clients_{datetime.utcnow().strftime('%Y%m%d%H%M')}.csv", client_csv, True)

# 2. Generate HKEX & Global Trades (including 5% deliberate dirty records for DLT Expectations)
tickers = [("0700.HK", "Tencent", 410.0), ("0005.HK", "HSBC Holdings", 72.5),
           ("9988.HK", "Alibaba HK", 88.0), ("1299.HK", "AIA Group", 61.2), ("SPY", "SPDR S&P 500", 4550.0)]

trades = []
for _ in range(500):
    ticker, name, base_px = random.choice(tickers)
    qty = random.choice([100, 200, 500, 1000, -50])  # -50 triggers DLT quality drop!
    trades.append({
        "trade_id": str(uuid.uuid4()),
        "client_id": f"HKC-{random.randint(1001, 1050)}",
        "ticker": ticker,
        "security_name": name,
        "side": random.choice(["BUY", "SELL"]),
        "quantity": qty,
        "price_hkd": round(base_px * random.uniform(0.96, 1.04), 2),
        "trade_timestamp": (datetime.utcnow() - timedelta(minutes=random.randint(1, 1440))).isoformat()
    })

trades_ndjson = "\n".join([json.dumps(t) for t in trades])
dbutils.fs.put(f"{BASE_PATH}/trades/trades_{datetime.utcnow().strftime('%Y%m%d%H%M')}.json", trades_ndjson, True)
print("Successfully generated landing files in Unity Catalog Volume.")


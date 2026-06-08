# Databricks notebook source
# MAGIC %md
# MAGIC # Eagle Eye — Oil & Gas | Generate SCADA Production Data
# MAGIC **Notebook:** `synthetic/generate_scada_production`
# MAGIC
# MAGIC Generates 6 months of realistic wellhead SCADA production records and writes
# MAGIC directly into `bronze_scada_production`. Includes the demo failing record for
# MAGIC **WELL_948275** on **2025-02-14** — correct at Bronze, distorted by Silver bug.
# MAGIC
# MAGIC | Order | 4 | Output | `oil_gas_bronze.bronze_scada_production` |
# MAGIC |---|---|---|---|

# COMMAND ----------

import random
import hashlib
from datetime import datetime, timedelta, timezone, date

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType,
    DateType, TimestampType, BooleanType
)

# ── Config ────────────────────────────────────────────────────────────────────
CATALOG = "`eagleeye-uc`"
BRONZE  = f"{CATALOG}.oil_gas_bronze"
TABLE   = f"{BRONZE}.bronze_scada_production"

START_DATE   = date(2024, 8, 1)
END_DATE     = date(2025, 2, 14)
DEMO_WELL    = "WELL_948275"
DEMO_DATE    = date(2025, 2, 14)
BATCH_ID     = f"BATCH-SCADA-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}"

random.seed(42)

# ── Master data ───────────────────────────────────────────────────────────────
WELLS = {
    "WELL_948275": {"asset": "ASSET-TX-B12", "field": "PERMIAN-WOLFCAMP",   "region": "US_PERMIAN",    "base_bpd": 6682, "api": 41.2, "bsw": 3.8},
    "WELL_112034": {"asset": "ASSET-TX-B09", "field": "PERMIAN-SPRABERRY",  "region": "US_PERMIAN",    "base_bpd": 4210, "api": 38.7, "bsw": 5.1},
    "WELL_334501": {"asset": "ASSET-TX-B09", "field": "PERMIAN-BONE_SPRING","region": "US_PERMIAN",    "base_bpd": 5830, "api": 39.5, "bsw": 4.2},
    "WELL_765432": {"asset": "ASSET-LA-G04", "field": "HAYNESVILLE_SHALE",  "region": "GULF_COAST",    "base_bpd": 3100, "api": 44.0, "bsw": 2.1},
    "WELL_891023": {"asset": "ASSET-ND-W11", "field": "BAKKEN_FORMATION",   "region": "US_ROCKIES",    "base_bpd": 2870, "api": 42.3, "bsw": 6.5},
    "WELL_204817": {"asset": "ASSET-WY-P02", "field": "POWDER_RIVER_BASIN", "region": "US_ROCKIES",    "base_bpd": 1950, "api": 36.8, "bsw": 8.2},
    "WELL_573901": {"asset": "ASSET-OK-A07", "field": "ANADARKO_BASIN",     "region": "US_MIDCONTINENT","base_bpd": 1420, "api": 35.4, "bsw": 9.1},
}

date_range = (END_DATE - START_DATE).days + 1

# ── Data generation ───────────────────────────────────────────────────────────
print(f"Generating SCADA records for {len(WELLS)} wells × {date_range} days...")
records = []

for d_offset in range(date_range):
    prod_date = START_DATE + timedelta(days=d_offset)

    # Seasonal multiplier — winter dip, summer maintenance
    month_mult = {8: 1.02, 9: 1.00, 10: 1.05, 11: 0.97, 12: 0.93, 1: 0.90, 2: 0.95}.get(prod_date.month, 1.0)

    for well_id, meta in WELLS.items():
        base     = meta["base_bpd"]
        region   = meta["region"]
        noise    = random.gauss(0, base * 0.04)
        oil_rate = max(50.0, round(base * month_mult + noise, 2))
        water    = round(oil_rate * (meta["bsw"] / 100) * random.uniform(0.9, 1.1), 2)
        gas      = round(oil_rate * random.uniform(1.8, 2.4), 2)
        wh_press = round(random.gauss(1820, 60), 2)
        bsw      = round(meta["bsw"] + random.gauss(0, 0.3), 4)
        api      = round(meta["api"] + random.gauss(0, 0.15), 4)

        event_id = hashlib.md5(f"{well_id}{prod_date}".encode()).hexdigest()

        records.append({
            "scada_event_id":        event_id,
            "well_id":               well_id,
            "asset_id":              meta["asset"],
            "field_id":              meta["field"],
            "region":                region,
            "sensor_type":           "SEPARATOR",
            "gross_liquid_bpd":      round(oil_rate + water, 2),
            "oil_rate_bpd":          oil_rate,
            "gas_rate_mcfd":         gas,
            "water_rate_bpd":        water,
            "wellhead_pressure_psi": wh_press,
            "bsw_pct":               bsw,
            "api_gravity":           api,
            "sensor_status":         "ACTIVE",
            "production_date":       prod_date,
            "ingestion_ts":          datetime.combine(prod_date, datetime.min.time()).replace(tzinfo=timezone.utc),
            "batch_id":              BATCH_ID,
            "source_system":         "PI_HISTORIAN",
        })

total_before_demo = len(records)
print(f"  Historical records: {total_before_demo:,}")

# ── DEMO FAILURE RECORD — WELL_948275 / 2025-02-14 ────────────────────────────
# Bronze is CORRECT. The bug lives in the Silver transformation.
# actual production is fine; Silver v2.7.1 will double-apply shrinkage factor.
demo_meta = WELLS[DEMO_WELL]
records.append({
    "scada_event_id":        "SCADA-DEMO-WELL948275-20250214",
    "well_id":               DEMO_WELL,
    "asset_id":              demo_meta["asset"],
    "field_id":              demo_meta["field"],
    "region":                demo_meta["region"],
    "sensor_type":           "SEPARATOR",
    "gross_liquid_bpd":      6942.30,      # gross liquid including water
    "oil_rate_bpd":          6682.00,      # ← CORRECT gross oil (Bronze is clean)
    "gas_rate_mcfd":         13891.40,
    "water_rate_bpd":        260.30,
    "wellhead_pressure_psi": 1847.20,
    "bsw_pct":               3.80,         # shrinkage_factor = 1 - 0.038 - 0.0038 = 0.9582
    "api_gravity":           41.20,
    "sensor_status":         "ACTIVE",
    "production_date":       DEMO_DATE,
    "ingestion_ts":          datetime(2025, 2, 14, 6, 0, 0, tzinfo=timezone.utc),
    "batch_id":              BATCH_ID,
    "source_system":         "PI_HISTORIAN",
})
print(f"  Demo failure record injected: {DEMO_WELL} / {DEMO_DATE} (gross=6,682 bbls — CORRECT in Bronze)")

# ── Write to Bronze ───────────────────────────────────────────────────────────
pdf = pd.DataFrame(records)
for c in ["gross_liquid_bpd","oil_rate_bpd","gas_rate_mcfd","water_rate_bpd",
          "wellhead_pressure_psi","bsw_pct","api_gravity"]:
    pdf[c] = pd.to_numeric(pdf[c], errors="coerce")

df = spark.createDataFrame(pdf)
df = (
    df
    .withColumn("gross_liquid_bpd",      F.col("gross_liquid_bpd").cast(DecimalType(12,4)))
    .withColumn("oil_rate_bpd",          F.col("oil_rate_bpd").cast(DecimalType(12,4)))
    .withColumn("gas_rate_mcfd",         F.col("gas_rate_mcfd").cast(DecimalType(12,4)))
    .withColumn("water_rate_bpd",        F.col("water_rate_bpd").cast(DecimalType(12,4)))
    .withColumn("wellhead_pressure_psi", F.col("wellhead_pressure_psi").cast(DecimalType(10,2)))
    .withColumn("bsw_pct",               F.col("bsw_pct").cast(DecimalType(8,4)))
    .withColumn("api_gravity",           F.col("api_gravity").cast(DecimalType(8,4)))
)

df.write.format("delta").mode("overwrite").partitionBy("region","production_date").saveAsTable(TABLE)
count = spark.table(TABLE).count()
print(f"\n✅  bronze_scada_production — {count:,} rows written → {TABLE}")

# COMMAND ----------

# MAGIC %md ### Validation

# COMMAND ----------

spark.sql(f"""
SELECT region, sensor_status, COUNT(*) AS records,
       ROUND(AVG(oil_rate_bpd),1) AS avg_oil_bpd,
       MIN(production_date) AS min_date, MAX(production_date) AS max_date
FROM {TABLE}
GROUP BY region, sensor_status
ORDER BY region
""").show()
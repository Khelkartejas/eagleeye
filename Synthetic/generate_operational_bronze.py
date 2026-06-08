# Databricks notebook source
# MAGIC %md
# MAGIC # Eagle Eye — Oil & Gas | Generate Pipeline, Refinery, Inventory & Custody Data
# MAGIC **Notebook:** `synthetic/generate_operational_bronze`
# MAGIC
# MAGIC Generates and writes Bronze data for:
# MAGIC - `bronze_pipeline_flow`
# MAGIC - `bronze_refinery_operations`
# MAGIC - `bronze_tank_inventory`
# MAGIC - `bronze_custody_transfer`
# MAGIC
# MAGIC | Order | 5 | Outputs | 4 Bronze tables |
# MAGIC |---|---|---|---|

# COMMAND ----------

import random, hashlib
from datetime import datetime, timedelta, timezone, date

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

CATALOG = "eagleeye-uc"
BRONZE  = f"{CATALOG}.oil_gas_bronze"

START_DATE = date(2024, 8, 1)
END_DATE   = date(2025, 2, 14)
DEMO_DATE  = date(2025, 2, 14)
DEMO_BATCH = "BATCH_78452"
BATCH_ID   = f"BATCH-OPS-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}"

random.seed(77)
date_range = (END_DATE - START_DATE).days + 1

# ── Shared master data ────────────────────────────────────────────────────────
PIPELINES = {
    "PL-TX-001": {"segment": "SEG-TX-001-A", "region": "US_PERMIAN",    "capacity_bpd": 80000},
    "PL-TX-002": {"segment": "SEG-TX-002-B", "region": "GULF_COAST",    "capacity_bpd": 60000},
    "PL-ND-001": {"segment": "SEG-ND-001-A", "region": "US_ROCKIES",    "capacity_bpd": 35000},
}
REFINERIES = {
    "REFINERY-TX-004": {"units": ["CDU-03","VDU-01"], "region": "GULF_COAST",  "throughput_bpd": 95000},
    "REFINERY-LA-002": {"units": ["CDU-01","FCC-02"],  "region": "GULF_COAST",  "throughput_bpd": 72000},
    "REFINERY-OK-001": {"units": ["CDU-02"],           "region": "US_MIDCONTINENT","throughput_bpd": 48000},
}
TERMINALS  = ["TERM-TX-001","TERM-TX-002","TERM-LA-001","TERM-ND-001"]
PRODUCTS   = ["NAPHTHA","DIESEL","LPG","FUEL_OIL","KEROSENE"]

# COMMAND ----------

# MAGIC %md ## 1. bronze_pipeline_flow

# COMMAND ----------

CATALOG='eagleeye-uc'

# COMMAND ----------

# DBTITLE 1,Cell 4
TABLE_FLOW = f"`{CATALOG}`.oil_gas_bronze.bronze_pipeline_flow"

flow_records = []
batch_seq = 70000

for d_offset in range(date_range):
    ev_date = START_DATE + timedelta(days=d_offset)
    for pl_id, meta in PIPELINES.items():
        injected    = meta["capacity_bpd"] * random.uniform(0.72, 0.94)
        meter_factor= round(random.uniform(0.99950, 1.00050), 6)
        pressure    = round(random.gauss(680, 30), 2)
        temp        = round(random.gauss(85, 5), 2)
        batch_seq  += 1
        event_id    = hashlib.md5(f"{pl_id}{ev_date}".encode()).hexdigest()

        flow_records.append({
            "flow_event_id":     event_id,
            "meter_station_id":  f"MS-{pl_id.split('-')[1]}-{pl_id.split('-')[2]}-01",
            "pipeline_id":       pl_id,
            "segment_id":        meta["segment"],
            "batch_id_custody":  f"BATCH_{batch_seq:06d}",
            "hydrocarbon_type":  "CRUDE_OIL",
            "crude_grade":       "WTI",
            "flow_volume_bbls":  round(injected, 4),
            "flow_direction":    "INJECT",
            "pressure_avg_psi":  pressure,
            "temperature_avg_f": temp,
            "meter_factor":      meter_factor,
            "bsw_pct":           round(random.uniform(0.5, 4.0), 4),
            "meter_status":      "GOOD",
            "event_date":        ev_date,
            "region":            meta["region"],
            "ingestion_ts":      datetime.combine(ev_date, datetime.min.time()).replace(tzinfo=timezone.utc),
            "batch_id":          BATCH_ID,
            "source_system":     "FLOW_COMPUTER",
        })

# Demo: BATCH_78452 on DEMO_DATE
flow_records.append({
    "flow_event_id":     "FLOW-DEMO-PL-TX-001-20250214",
    "meter_station_id":  "MS-TX-001-01",
    "pipeline_id":       "PL-TX-001",
    "segment_id":        "SEG-TX-001-A",
    "batch_id_custody":  DEMO_BATCH,
    "hydrocarbon_type":  "CRUDE_OIL",
    "crude_grade":       "WTI",
    "flow_volume_bbls":  57840.0000,   # actual pipeline injection — correct
    "flow_direction":    "INJECT",
    "pressure_avg_psi":  692.40,
    "temperature_avg_f": 87.20,
    "meter_factor":      0.999982,
    "bsw_pct":           3.8000,
    "meter_status":      "GOOD",
    "event_date":        DEMO_DATE,
    "region":            "US_PERMIAN",
    "ingestion_ts":      datetime(2025, 2, 14, 6, 0, tzinfo=timezone.utc),
    "batch_id":          BATCH_ID,
    "source_system":     "FLOW_COMPUTER",
})

pdf_flow = pd.DataFrame(flow_records)
for c in ["flow_volume_bbls","pressure_avg_psi","temperature_avg_f","meter_factor","bsw_pct"]:
    pdf_flow[c] = pd.to_numeric(pdf_flow[c], errors="coerce")

df_flow = spark.createDataFrame(pdf_flow)
df_flow = (
    df_flow
    .withColumn("flow_volume_bbls",  F.col("flow_volume_bbls").cast(DecimalType(14,4)))
    .withColumn("pressure_avg_psi",  F.col("pressure_avg_psi").cast(DecimalType(10,2)))
    .withColumn("temperature_avg_f", F.col("temperature_avg_f").cast(DecimalType(8,2)))
    .withColumn("meter_factor",      F.col("meter_factor").cast(DecimalType(10,6)))
    .withColumn("bsw_pct",           F.col("bsw_pct").cast(DecimalType(8,4)))
)

df_flow.write.format("delta").mode("overwrite").partitionBy("region","event_date").saveAsTable(TABLE_FLOW)
display(spark.table(TABLE_FLOW))

# COMMAND ----------

TABLE_FLOW = f"`{CATALOG}`.oil_gas_bronze.bronze_pipeline_flow"

flow_records = []
batch_seq = 70000

for d_offset in range(date_range):
    ev_date = START_DATE + timedelta(days=d_offset)
    for pl_id, meta in PIPELINES.items():
        injected    = meta["capacity_bpd"] * random.uniform(0.72, 0.94)
        meter_factor= round(random.uniform(0.99950, 1.00050), 6)
        pressure    = round(random.gauss(680, 30), 2)
        temp        = round(random.gauss(85, 5), 2)
        batch_seq  += 1
        event_id    = hashlib.md5(f"{pl_id}{ev_date}".encode()).hexdigest()

        flow_records.append({
            "flow_event_id":     event_id,
            "meter_station_id":  f"MS-{pl_id.split('-')[1]}-{pl_id.split('-')[2]}-01",
            "pipeline_id":       pl_id,
            "segment_id":        meta["segment"],
            "batch_id_custody":  f"BATCH_{batch_seq:06d}",
            "hydrocarbon_type":  "CRUDE_OIL",
            "crude_grade":       "WTI",
            "flow_volume_bbls":  round(injected, 4),
            "flow_direction":    "INJECT",
            "pressure_avg_psi":  pressure,
            "temperature_avg_f": temp,
            "meter_factor":      meter_factor,
            "bsw_pct":           round(random.uniform(0.5, 4.0), 4),
            "meter_status":      "GOOD",
            "event_date":        ev_date,
            "region":            meta["region"],
            "ingestion_ts":      datetime.combine(ev_date, datetime.min.time()).replace(tzinfo=timezone.utc),
            "batch_id":          BATCH_ID,
            "source_system":     "FLOW_COMPUTER",
        })

# Demo: BATCH_78452 on DEMO_DATE
flow_records.append({
    "flow_event_id":     "FLOW-DEMO-PL-TX-001-20250214",
    "meter_station_id":  "MS-TX-001-01",
    "pipeline_id":       "PL-TX-001",
    "segment_id":        "SEG-TX-001-A",
    "batch_id_custody":  DEMO_BATCH,
    "hydrocarbon_type":  "CRUDE_OIL",
    "crude_grade":       "WTI",
    "flow_volume_bbls":  57840.0000,   # actual pipeline injection — correct
    "flow_direction":    "INJECT",
    "pressure_avg_psi":  692.40,
    "temperature_avg_f": 87.20,
    "meter_factor":      0.999982,
    "bsw_pct":           3.8000,
    "meter_status":      "GOOD",
    "event_date":        DEMO_DATE,
    "region":            "US_PERMIAN",
    "ingestion_ts":      datetime(2025, 2, 14, 6, 0, tzinfo=timezone.utc),
    "batch_id":          BATCH_ID,
    "source_system":     "FLOW_COMPUTER",
})

pdf_flow = pd.DataFrame(flow_records)
for c in ["flow_volume_bbls","pressure_avg_psi","temperature_avg_f","meter_factor","bsw_pct"]:
    pdf_flow[c] = pd.to_numeric(pdf_flow[c], errors="coerce")

df_flow = spark.createDataFrame(pdf_flow)
df_flow = (
    df_flow
    .withColumn("flow_volume_bbls",  F.col("flow_volume_bbls").cast(DecimalType(14,4)))
    .withColumn("pressure_avg_psi",  F.col("pressure_avg_psi").cast(DecimalType(10,2)))
    .withColumn("temperature_avg_f", F.col("temperature_avg_f").cast(DecimalType(8,2)))
    .withColumn("meter_factor",      F.col("meter_factor").cast(DecimalType(10,6)))
    .withColumn("bsw_pct",           F.col("bsw_pct").cast(DecimalType(8,4)))
)

df_flow.write.format("delta").mode("overwrite").partitionBy("region","event_date").saveAsTable(TABLE_FLOW)
print(f"✓  bronze_pipeline_flow: {spark.table(TABLE_FLOW).count():,} rows")

# COMMAND ----------

TABLE_FLOW = f"`{CATALOG}`.oil_gas_bronze.bronze_pipeline_flow"

flow_records = []
batch_seq = 70000

for d_offset in range(date_range):
    ev_date = START_DATE + timedelta(days=d_offset)
    for pl_id, meta in PIPELINES.items():
        injected    = meta["capacity_bpd"] * random.uniform(0.72, 0.94)
        meter_factor= round(random.uniform(0.99950, 1.00050), 6)
        pressure    = round(random.gauss(680, 30), 2)
        temp        = round(random.gauss(85, 5), 2)
        batch_seq  += 1
        event_id    = hashlib.md5(f"{pl_id}{ev_date}".encode()).hexdigest()

        flow_records.append({
            "flow_event_id":     event_id,
            "meter_station_id":  f"MS-{pl_id.split('-')[1]}-{pl_id.split('-')[2]}-01",
            "pipeline_id":       pl_id,
            "segment_id":        meta["segment"],
            "batch_id_custody":  f"BATCH_{batch_seq:06d}",
            "hydrocarbon_type":  "CRUDE_OIL",
            "crude_grade":       "WTI",
            "flow_volume_bbls":  round(injected, 4),
            "flow_direction":    "INJECT",
            "pressure_avg_psi":  pressure,
            "temperature_avg_f": temp,
            "meter_factor":      meter_factor,
            "bsw_pct":           round(random.uniform(0.5, 4.0), 4),
            "meter_status":      "GOOD",
            "event_date":        ev_date,
            "region":            meta["region"],
            "ingestion_ts":      datetime.combine(ev_date, datetime.min.time()).replace(tzinfo=timezone.utc),
            "batch_id":          BATCH_ID,
            "source_system":     "FLOW_COMPUTER",
        })

# Demo: BATCH_78452 on DEMO_DATE
flow_records.append({
    "flow_event_id":     "FLOW-DEMO-PL-TX-001-20250214",
    "meter_station_id":  "MS-TX-001-01",
    "pipeline_id":       "PL-TX-001",
    "segment_id":        "SEG-TX-001-A",
    "batch_id_custody":  DEMO_BATCH,
    "hydrocarbon_type":  "CRUDE_OIL",
    "crude_grade":       "WTI",
    "flow_volume_bbls":  57840.0000,   # actual pipeline injection — correct
    "flow_direction":    "INJECT",
    "pressure_avg_psi":  692.40,
    "temperature_avg_f": 87.20,
    "meter_factor":      0.999982,
    "bsw_pct":           3.8000,
    "meter_status":      "GOOD",
    "event_date":        DEMO_DATE,
    "region":            "US_PERMIAN",
    "ingestion_ts":      datetime(2025, 2, 14, 6, 0, tzinfo=timezone.utc),
    "batch_id":          BATCH_ID,
    "source_system":     "FLOW_COMPUTER",
})

pdf_flow = pd.DataFrame(flow_records)
for c in ["flow_volume_bbls","pressure_avg_psi","temperature_avg_f","meter_factor","bsw_pct"]:
    pdf_flow[c] = pd.to_numeric(pdf_flow[c], errors="coerce")

df_flow = spark.createDataFrame(pdf_flow)
df_flow = (
    df_flow
    .withColumn("flow_volume_bbls",  F.col("flow_volume_bbls").cast(DecimalType(14,4)))
    .withColumn("pressure_avg_psi",  F.col("pressure_avg_psi").cast(DecimalType(10,2)))
    .withColumn("temperature_avg_f", F.col("temperature_avg_f").cast(DecimalType(8,2)))
    .withColumn("meter_factor",      F.col("meter_factor").cast(DecimalType(10,6)))
    .withColumn("bsw_pct",           F.col("bsw_pct").cast(DecimalType(8,4)))
)

df_flow.write.format("delta").mode("overwrite").partitionBy("region","event_date").saveAsTable(TABLE_FLOW)
print(f"✓  bronze_pipeline_flow: {spark.table(TABLE_FLOW).count():,} rows")

# COMMAND ----------

# MAGIC %md ## 2. bronze_refinery_operations

# COMMAND ----------

TABLE_REF = "`eagleeye-uc`.bronze.bronze_refinery_operations"

ref_records = []
for d_offset in range(date_range):
    ev_date = START_DATE + timedelta(days=d_offset)
    for ref_id, meta in REFINERIES.items():
        for unit_id in meta["units"]:
            throughput  = meta["throughput_bpd"] * random.uniform(0.78, 0.95)
            intake      = throughput * random.uniform(0.70, 0.85)
            product     = random.choice(PRODUCTS)
            yield_pct   = round(random.gauss(72.5, 3.5), 4)
            prod_vol    = round(intake * yield_pct / 100, 4)
            ev_id       = hashlib.md5(f"{ref_id}{unit_id}{ev_date}".encode()).hexdigest()

            ref_records.append({
                "refinery_event_id":    ev_id,
                "refinery_id":          ref_id,
                "unit_id":              unit_id,
                "event_type":           "INTAKE" if "CDU" in unit_id else "YIELD",
                "crude_blend_code":     "WTI-PERMIAN-B12",
                "intake_volume_bbls":   round(intake, 4) if "CDU" in unit_id else None,
                "product_code":         product,
                "product_volume_bbls":  round(prod_vol, 4),
                "yield_pct":            yield_pct,
                "unit_throughput_bpd":  round(throughput, 4),
                "feed_temperature_f":   round(random.gauss(650, 15), 2),
                "energy_mmbtu":         round(throughput * 0.085, 4),
                "event_date":           ev_date,
                "region":               meta["region"],
                "ingestion_ts":         datetime.combine(ev_date, datetime.min.time()).replace(tzinfo=timezone.utc),
                "batch_id":             BATCH_ID,
                "source_system":        "DCS_OPC",
            })

# Demo refinery record — opening inventory CORRECT (48,210 bbls)
ref_records.append({
    "refinery_event_id":    "REF-DEMO-TX004-CDU03-20250214",
    "refinery_id":          "REFINERY-TX-004",
    "unit_id":              "CDU-03",
    "event_type":           "INTAKE",
    "crude_blend_code":     "WTI-PERMIAN-B12",
    "intake_volume_bbls":   47312.0000,   # intake to CDU — correct
    "product_code":         "DIESEL",
    "product_volume_bbls":  33962.6400,
    "yield_pct":            71.7800,
    "unit_throughput_bpd":  52000.0000,
    "feed_temperature_f":   648.50,
    "energy_mmbtu":         4420.0000,
    "event_date":           DEMO_DATE,
    "region":               "GULF_COAST",
    "ingestion_ts":         datetime(2025, 2, 14, 6, 0, tzinfo=timezone.utc),
    "batch_id":             BATCH_ID,
    "source_system":        "DCS_OPC",
})

pdf_ref = pd.DataFrame(ref_records)
for c in ["intake_volume_bbls","product_volume_bbls","yield_pct","unit_throughput_bpd",
          "feed_temperature_f","energy_mmbtu"]:
    pdf_ref[c] = pd.to_numeric(pdf_ref[c], errors="coerce")

df_ref = spark.createDataFrame(pdf_ref)
df_ref = (
    df_ref
    .withColumn("intake_volume_bbls",   F.col("intake_volume_bbls").cast(DecimalType(14,4)))
    .withColumn("product_volume_bbls",  F.col("product_volume_bbls").cast(DecimalType(14,4)))
    .withColumn("yield_pct",            F.col("yield_pct").cast(DecimalType(8,4)))
    .withColumn("unit_throughput_bpd",  F.col("unit_throughput_bpd").cast(DecimalType(12,4)))
    .withColumn("feed_temperature_f",   F.col("feed_temperature_f").cast(DecimalType(8,2)))
    .withColumn("energy_mmbtu",         F.col("energy_mmbtu").cast(DecimalType(12,4)))
)

df_ref.write.format("delta").mode("overwrite").partitionBy("region","event_date").saveAsTable(TABLE_REF)
print(f"✓  bronze_refinery_operations: {spark.table(TABLE_REF).count():,} rows")

# COMMAND ----------

# MAGIC %md ## 3. bronze_tank_inventory

# COMMAND ----------


TABLE_INV = "`eagleeye-uc`.bronze.bronze_tank_inventory"

inv_records = []
for terminal_id in TERMINALS:
    region = "US_PERMIAN" if "TX" in terminal_id else "GULF_COAST" if "LA" in terminal_id else "US_ROCKIES"
    for d_offset in range(date_range):
        snap_date   = START_DATE + timedelta(days=d_offset)
        gross       = round(random.gauss(48000, 2500), 4)
        water_cut   = round(random.uniform(0.5, 5.0), 4)
        net         = round(gross * (1 - water_cut / 100), 4)
        ats         = round(net * random.uniform(0.92, 0.98), 4)
        snap_id     = hashlib.md5(f"{terminal_id}{snap_date}".encode()).hexdigest()

        inv_records.append({
            "tank_snapshot_id": snap_id,
            "tank_id":          f"TK-{terminal_id}-001",
            "terminal_id":      terminal_id,
            "asset_id":         f"ASSET-{terminal_id.split('-')[1]}-T01",
            "hydrocarbon_type": "CRUDE_OIL",
            "crude_grade":      "WTI",
            "gross_volume_bbls":gross,
            "net_volume_bbls":  net,
            "available_to_ship":ats,
            "water_cut_pct":    water_cut,
            "temperature_f":    round(random.gauss(72, 4), 2),
            "api_gravity":      round(random.gauss(40.5, 1.2), 4),
            "gauge_method":     random.choice(["ATG","RADAR"]),
            "gauge_certified":  True,
            "snapshot_date":    snap_date,
            "region":           region,
            "ingestion_ts":     datetime.combine(snap_date, datetime.min.time()).replace(tzinfo=timezone.utc),
            "batch_id":         BATCH_ID,
            "source_system":    "ATG_CONTROLLER",
        })

# Demo tank snapshot — available_to_ship = 48,210 bbls (CORRECT in Bronze)
inv_records.append({
    "tank_snapshot_id": "INV-DEMO-TERM-TX-001-20250214",
    "tank_id":          "TK-TERM-TX-001-003",
    "terminal_id":      "TERM-TX-001",
    "asset_id":         "ASSET-TX-B12",
    "hydrocarbon_type": "CRUDE_OIL",
    "crude_grade":      "WTI",
    "gross_volume_bbls":50010.0000,
    "net_volume_bbls":  48210.0000,  # ← CORRECT Bronze value
    "available_to_ship":46800.0000,
    "water_cut_pct":    3.5980,
    "temperature_f":    71.40,
    "api_gravity":      41.20,
    "gauge_method":     "ATG",
    "gauge_certified":  True,
    "snapshot_date":    DEMO_DATE,
    "region":           "US_PERMIAN",
    "ingestion_ts":     datetime(2025, 2, 14, 21, 0, tzinfo=timezone.utc),
    "batch_id":         BATCH_ID,
    "source_system":    "ATG_CONTROLLER",
})

pdf_inv = pd.DataFrame(inv_records)
for c in ["gross_volume_bbls","net_volume_bbls","available_to_ship","water_cut_pct","temperature_f","api_gravity"]:
    pdf_inv[c] = pd.to_numeric(pdf_inv[c], errors="coerce")

df_inv = spark.createDataFrame(pdf_inv)
df_inv = (
    df_inv
    .withColumn("gross_volume_bbls",  F.col("gross_volume_bbls").cast(DecimalType(14,4)))
    .withColumn("net_volume_bbls",    F.col("net_volume_bbls").cast(DecimalType(14,4)))
    .withColumn("available_to_ship",  F.col("available_to_ship").cast(DecimalType(14,4)))
    .withColumn("water_cut_pct",      F.col("water_cut_pct").cast(DecimalType(8,4)))
    .withColumn("temperature_f",      F.col("temperature_f").cast(DecimalType(8,2)))
    .withColumn("api_gravity",        F.col("api_gravity").cast(DecimalType(8,4)))
)

df_inv.write.format("delta").mode("overwrite").partitionBy("region","snapshot_date").saveAsTable(TABLE_INV)
print(f"✓  bronze_tank_inventory: {spark.table(TABLE_INV).count():,} rows")

# COMMAND ----------

# MAGIC %md ## 4. bronze_custody_transfer

# COMMAND ----------

TABLE_CUST = "`eagleeye-uc`.bronze.bronze_custody_transfer"

cust_records = []
batch_c = 78000
for d_offset in range(date_range):
    trf_date = START_DATE + timedelta(days=d_offset)
    # 2–4 transfers per day
    for _ in range(random.randint(2, 4)):
        batch_c  += 1
        gross     = round(random.uniform(18000, 58000), 4)
        bsw       = round(random.uniform(1.5, 5.0), 4)
        net       = round(gross * (1 - bsw / 100), 4)
        price     = round(random.gauss(79.5, 3.2), 4)
        ev_id     = hashlib.md5(f"CUST-{batch_c}{trf_date}".encode()).hexdigest()
        region    = random.choice(["US_PERMIAN","GULF_COAST","US_ROCKIES"])

        cust_records.append({
            "custody_event_id":       ev_id,
            "batch_id_custody":       f"BATCH_{batch_c:06d}",
            "bol_number":             f"BOL-{trf_date.strftime('%Y%m%d')}-{batch_c:04d}",
            "transfer_type":          random.choice(["PIPELINE","TRUCK"]),
            "from_terminal_id":       random.choice(TERMINALS),
            "to_terminal_id":         "REFINERY-TX-004",
            "seller_entity":          "PermianCo Exploration LLC",
            "buyer_entity":           "GulfCoast Refining Corp",
            "hydrocarbon_type":       "CRUDE_OIL",
            "crude_grade":            "WTI",
            "gross_volume_bbls":      gross,
            "net_volume_bbls":        net,
            "api_gravity":            round(random.gauss(40.5, 1.1), 4),
            "sulfur_content_pct":     round(random.uniform(0.25, 0.65), 4),
            "settlement_price_usd_bbl":price,
            "total_value_usd":        round(net * price, 2),
            "transfer_date":          trf_date,
            "approved_by":            None,
            "approval_ts":            None,
            "region":                 region,
            "ingestion_ts":           datetime.combine(trf_date, datetime.min.time()).replace(tzinfo=timezone.utc),
            "batch_id":               BATCH_ID,
            "source_system":          "TMS",
        })

# Demo custody transfer — BATCH_78452, CORRECT gross volume, Finance-approved before bug rerun
cust_records.append({
    "custody_event_id":       "CUST-DEMO-BATCH78452-20250214",
    "batch_id_custody":       DEMO_BATCH,
    "bol_number":             "BOL-20250214-7845",
    "transfer_type":          "PIPELINE",
    "from_terminal_id":       "TERM-TX-001",
    "to_terminal_id":         "REFINERY-TX-004",
    "seller_entity":          "PermianCo Exploration LLC",
    "buyer_entity":           "GulfCoast Refining Corp",
    "hydrocarbon_type":       "CRUDE_OIL",
    "crude_grade":            "WTI",
    "gross_volume_bbls":      6682.0000,
    "net_volume_bbls":        6390.4000,   # net = 6682 × (1 − 0.038 − 0.0038) = 6390.4
    "api_gravity":            41.2000,
    "sulfur_content_pct":     0.3800,
    "settlement_price_usd_bbl":79.4000,
    "total_value_usd":        507417.76,   # 6390.4 × $79.40 — correct settlement
    "transfer_date":          DEMO_DATE,
    "approved_by":            "fin.mgr.singh@operator.com",  # ← approved at 10:05 AM
    "approval_ts":            datetime(2025, 2, 14, 10, 5, 0, tzinfo=timezone.utc),
    "region":                 "US_PERMIAN",
    "ingestion_ts":           datetime(2025, 2, 14, 6, 0, tzinfo=timezone.utc),
    "batch_id":               BATCH_ID,
    "source_system":          "TMS",
})

pdf_cust = pd.DataFrame(cust_records)
for c in ["gross_volume_bbls","net_volume_bbls","api_gravity","sulfur_content_pct",
          "settlement_price_usd_bbl","total_value_usd"]:
    pdf_cust[c] = pd.to_numeric(pdf_cust[c], errors="coerce")

df_cust = spark.createDataFrame(pdf_cust)
df_cust = (
    df_cust
    .withColumn("gross_volume_bbls",          F.col("gross_volume_bbls").cast(DecimalType(14,4)))
    .withColumn("net_volume_bbls",            F.col("net_volume_bbls").cast(DecimalType(14,4)))
    .withColumn("api_gravity",                F.col("api_gravity").cast(DecimalType(8,4)))
    .withColumn("sulfur_content_pct",         F.col("sulfur_content_pct").cast(DecimalType(8,4)))
    .withColumn("settlement_price_usd_bbl",   F.col("settlement_price_usd_bbl").cast(DecimalType(12,4)))
    .withColumn("total_value_usd",            F.col("total_value_usd").cast(DecimalType(16,2)))
)

df_cust.write.format("delta").mode("overwrite").partitionBy("region","transfer_date").saveAsTable(TABLE_CUST)
print(f"✓  bronze_custody_transfer: {spark.table(TABLE_CUST).count():,} rows")

# COMMAND ----------

# MAGIC %sql 
# MAGIC select * from `eagleeye-uc`.bronze.bronze_custody_transfer

# COMMAND ----------

print("\n✅  All operational Bronze tables generated.")
print(f"   Pipeline flow  : {spark.table(TABLE_FLOW).count():,}")
print(f"   Refinery ops   : {spark.table(TABLE_REF).count():,}")
print(f"   Tank inventory : {spark.table(TABLE_INV).count():,}")
print(f"   Custody txfr   : {spark.table(TABLE_CUST).count():,}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT current_catalog(), current_schema();

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO oil_gas_bronze.bronze_refinery_operations
# MAGIC SELECT *
# MAGIC FROM bronze.bronze_refinery_operations;

# COMMAND ----------

# MAGIC %sql SHOW TABLES IN `eagleeye-uc`.oil_gas_bronze;

# COMMAND ----------

# MAGIC %sql SHOW TABLES IN `eagleeye-uc`.bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO `eagleeye-uc`.oil_gas_bronze.bronze_refinery_operations
# MAGIC SELECT *
# MAGIC FROM `eagleeye-uc`.bronze.bronze_refinery_operations;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO `eagleeye-uc`.oil_gas_bronze.bronze_tank_inventory
# MAGIC SELECT *
# MAGIC FROM `eagleeye-uc`.bronze.bronze_tank_inventory;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO `eagleeye-uc`.oil_gas_bronze.bronze_custody_transfer
# MAGIC SELECT *
# MAGIC FROM `eagleeye-uc`.bronze.bronze_custody_transfer;
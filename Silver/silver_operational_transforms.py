# Databricks notebook source
# MAGIC %md
# MAGIC # Eagle Eye — Oil & Gas | Silver: Pipeline Balance, Refinery Inventory & Custody Validation
# MAGIC **Notebook:** `silver/silver_operational_transforms`
# MAGIC
# MAGIC Runs three Silver transformations in sequence:
# MAGIC 1. `silver_pipeline_balance` — UFC detection
# MAGIC 2. `silver_refinery_inventory` — mass balance (buggy: sign reversal)
# MAGIC 3. `silver_custody_validation` — ASTM cross-party check
# MAGIC
# MAGIC | Order | 8 | Widget | pipeline_mode (clean / buggy) |
# MAGIC |---|---|---|---|

# COMMAND ----------

dbutils.widgets.dropdown("pipeline_mode", "clean", ["clean", "buggy"],
                         "Pipeline Mode")
pipeline_mode = dbutils.widgets.get("pipeline_mode")

CATALOG = "`eagleeye-uc`"
BRONZE  = f"{CATALOG}.oil_gas_bronze"
SILVER  = f"{CATALOG}.oil_gas_silver"

PIPELINE_VERSION = "v2.7.1" if pipeline_mode == "buggy" else "v2.7.0"
BATCH_ID = f"BATCH-SLV-OPS-{PIPELINE_VERSION}"
DEMO_DATE  = "2025-02-14"

import hashlib
from pyspark.sql import functions as F, Window
from pyspark.sql.types import DecimalType, BooleanType

print(f"Pipeline mode: {pipeline_mode} ({PIPELINE_VERSION})")

# ══════════════════════════════════════════════════════════════════════════════

# COMMAND ----------

# MAGIC %md ## Part 1 — silver_pipeline_balance

# COMMAND ----------

TARGET_PIPE = f"{CATALOG}.oil_gas_silver.silver_pipeline_balance"

# Aggregate pipeline flow by segment and date
df_flow = (
    spark.table(f"{BRONZE}.bronze_pipeline_flow")
    .groupBy("pipeline_id", "segment_id", "region", F.col("event_date").alias("balance_date"))
    .agg(
        F.sum(F.when(F.col("flow_direction") == "INJECT",   F.col("flow_volume_bbls")).otherwise(F.lit(0))).alias("injected_volume_bbls"),
        F.sum(F.when(F.col("flow_direction") == "RECEIVE",  F.col("flow_volume_bbls")).otherwise(F.lit(0))).alias("delivered_volume_bbls"),
    )
)

# Simple linefill model: ~2.5% of injected stays in-pipe
df_balance = (
    df_flow
    .withColumn("line_fill_bbls",
        (F.col("injected_volume_bbls") * F.lit(0.025)).cast(DecimalType(14,4))
    )
    .withColumn("ufc_bbls",
        (F.col("injected_volume_bbls") - F.col("delivered_volume_bbls") - F.col("line_fill_bbls"))
        .cast(DecimalType(14,4))
    )
    .withColumn("ufc_pct",
        F.when(F.col("injected_volume_bbls") > 0,
            (F.col("ufc_bbls") / F.col("injected_volume_bbls") * 100).cast(DecimalType(10,6))
        ).otherwise(F.lit(0.0).cast(DecimalType(10,6)))
    )
    .withColumn("balance_status",
        F.when(F.abs(F.col("ufc_pct")) <= 0.20,  "BALANCED")
         .when(F.abs(F.col("ufc_pct")) <= 0.50,  "MINOR_LOSS")
         .when(F.abs(F.col("ufc_pct")) <= 1.00,  "MAJOR_LOSS")
         .otherwise("LEAK_SUSPECT")
    )
    .withColumn("leak_probability_score", F.lit(None).cast(DecimalType(8,4)))
    .withColumn("balance_id",
        F.sha2(F.concat_ws("|", F.col("pipeline_id"), F.col("segment_id"),
               F.col("balance_date").cast("string")), 256)
    )
    .withColumn("created_ts", F.current_timestamp())
    .withColumn("batch_id", F.lit(BATCH_ID))
    .select(
        "balance_id", "pipeline_id", "segment_id", "balance_date",
        F.col("injected_volume_bbls").cast(DecimalType(14,4)),
        F.col("delivered_volume_bbls").cast(DecimalType(14,4)),
        "line_fill_bbls", "ufc_bbls", "ufc_pct",
        "balance_status", "leak_probability_score", "region",
        "created_ts", "batch_id",
    )
)

df_balance.write.format("delta").mode("overwrite") \
    .partitionBy("region","balance_date").saveAsTable(TARGET_PIPE)
print(f"✓  silver_pipeline_balance: {spark.table(TARGET_PIPE).count():,} rows")

# ══════════════════════════════════════════════════════════════════════════════

# COMMAND ----------

# MAGIC %md ## Part 2 — silver_refinery_inventory
# MAGIC
# MAGIC **v2.7.0 (clean):** `closing = opening + receipts − intake`
# MAGIC
# MAGIC **v2.7.1 (BUG):** `closing = opening − receipts − intake` ← sign reversed!

# COMMAND ----------

TARGET_REF = f"{SILVER}.silver_refinery_inventory"

# Aggregate refinery operations to daily unit-level balance
df_ref_agg = (
    spark.table(f"{BRONZE}.bronze_refinery_operations")
    .groupBy("refinery_id", "unit_id", "region", F.col("event_date").alias("inventory_date"))
    .agg(
        F.sum(F.when(F.col("event_type") == "INTAKE",  F.col("intake_volume_bbls")).otherwise(F.lit(0))).alias("receipts_bbls"),
        F.sum(F.when(F.col("event_type") == "INTAKE",  F.col("unit_throughput_bpd") * F.lit(0.85)).otherwise(F.lit(0))).alias("intake_to_unit_bbls"),
        F.sum(F.coalesce(F.col("product_volume_bbls"), F.lit(0))).alias("product_yield_bbls"),
    )
)

# Simulate opening inventory (prior day closing or seed value)
df_with_opening = df_ref_agg.withColumn(
    "opening_inventory_bbls", F.lit(48210.0).cast(DecimalType(14,4))   # seed for demo
)

if pipeline_mode == "buggy":
    print("⚠  BUGGY v2.7.1 — receipts will be SUBTRACTED (sign reversed)")
    df_ref_inv = df_with_opening.withColumn(
        "closing_inventory_bbls",
        # BUG: minus instead of plus on receipts
        (F.col("opening_inventory_bbls") - F.col("receipts_bbls") - F.col("intake_to_unit_bbls"))
        .cast(DecimalType(14,4))
    )
else:
    print("✓  Clean v2.7.0 — receipts correctly ADDED to closing inventory")
    df_ref_inv = df_with_opening.withColumn(
        "closing_inventory_bbls",
        (F.col("opening_inventory_bbls") + F.col("receipts_bbls") - F.col("intake_to_unit_bbls"))
        .cast(DecimalType(14,4))
    )

df_ref_final = (
    df_ref_inv
    .withColumn("mass_balance_variance_pct",
        F.when(F.col("opening_inventory_bbls") > 0,
            ((F.col("closing_inventory_bbls") - F.col("opening_inventory_bbls")) /
             F.col("opening_inventory_bbls") * 100).cast(DecimalType(10,6))
        ).otherwise(F.lit(0.0).cast(DecimalType(10,6)))
    )
    .withColumn("inventory_status",
        F.when(F.abs(F.col("mass_balance_variance_pct")) <= 1.0,  "BALANCED")
         .when(F.abs(F.col("mass_balance_variance_pct")) <= 2.0,  "LOSS")
         .when(F.abs(F.col("mass_balance_variance_pct")) <= 5.0,  "GAIN")
         .otherwise("CRITICAL")
    )
    .withColumn("pipeline_version", F.lit(PIPELINE_VERSION))
    .withColumn("inventory_id",
        F.sha2(F.concat_ws("|", F.col("refinery_id"), F.col("unit_id"),
               F.col("inventory_date").cast("string")), 256)
    )
    .withColumn("created_ts", F.current_timestamp())
    .withColumn("batch_id", F.lit(BATCH_ID))
    .select(
        "inventory_id", "refinery_id", "unit_id", "inventory_date",
        F.col("opening_inventory_bbls").cast(DecimalType(14,4)),
        F.col("receipts_bbls").cast(DecimalType(14,4)),
        F.col("intake_to_unit_bbls").cast(DecimalType(14,4)),
        "closing_inventory_bbls",
        F.col("product_yield_bbls").cast(DecimalType(14,4)),
        "mass_balance_variance_pct", "inventory_status", "pipeline_version",
        "region", "created_ts", "batch_id",
    )
)

df_ref_final.write.format("delta").mode("overwrite") \
    .partitionBy("region","inventory_date").saveAsTable(TARGET_REF)
print(f"✓  silver_refinery_inventory: {spark.table(TARGET_REF).count():,} rows")

# Show demo record
spark.sql(f"""
SELECT refinery_id, unit_id, inventory_date,
       ROUND(opening_inventory_bbls,2) AS opening,
       ROUND(receipts_bbls,2)          AS receipts,
       ROUND(closing_inventory_bbls,2) AS closing,
       ROUND(mass_balance_variance_pct,4) AS variance_pct,
       inventory_status, pipeline_version
FROM {TARGET_REF}
WHERE refinery_id = 'REFINERY-TX-004' AND inventory_date = '{DEMO_DATE}'
""").show(truncate=False)

# ══════════════════════════════════════════════════════════════════════════════

# COMMAND ----------

# MAGIC %md ## Part 3 — silver_custody_validation
# MAGIC Cross-party volume check: sender vs receiver (ASTM D1250 ±0.25%).

# COMMAND ----------

TARGET_CUST = f"{SILVER}.silver_custody_validation"

df_cust = spark.table(f"{BRONZE}.bronze_custody_transfer")

# Simulate receiver volume: slight meter reading difference (~0.1–0.3%)
df_cust_val = (
    df_cust
    .withColumn("sender_volume_bbls", F.col("net_volume_bbls").cast(DecimalType(14,4)))
    .withColumn("receiver_volume_bbls",
        (F.col("net_volume_bbls") * (F.lit(1.0) - F.lit(0.002) * F.rand(seed=13)))
        .cast(DecimalType(14,4))
    )
    .withColumn("volume_variance_bbls",
        (F.col("sender_volume_bbls") - F.col("receiver_volume_bbls")).cast(DecimalType(14,4))
    )
    .withColumn("variance_pct",
        (F.col("volume_variance_bbls") / F.col("sender_volume_bbls") * 100)
        .cast(DecimalType(10,6))
    )
    .withColumn("quality_variance_flag", F.lit(False))
    .withColumn("validation_status",
        F.when(F.abs(F.col("variance_pct")) <= 0.25, "MATCHED")
         .when(F.abs(F.col("variance_pct")) <= 0.50, "TOLERANCE")
         .otherwise("DISPUTED")
    )
    .withColumn("dispute_reason",
        F.when(F.col("validation_status") == "DISPUTED",
               F.lit("Volume variance exceeds ASTM D1250 ±0.25% tolerance"))
    )
    .withColumn("validation_id",
        F.sha2(F.concat_ws("|", F.col("batch_id_custody"),
               F.col("transfer_date").cast("string")), 256)
    )
    .withColumn("created_ts", F.current_timestamp())
    .withColumn("batch_id", F.lit(BATCH_ID))
    .select(
        "validation_id", "batch_id_custody", "bol_number",
        F.col("transfer_date").alias("custody_date"),
        "sender_volume_bbls", "receiver_volume_bbls",
        "volume_variance_bbls", "variance_pct",
        F.col("api_gravity").alias("api_gravity_sender"),
        F.lit(None).cast(DecimalType(8,4)).alias("api_gravity_receiver"),
        "quality_variance_flag",
        F.col("total_value_usd").cast(DecimalType(16,2)).alias("settlement_value_usd"),
        "validation_status", "dispute_reason", "region",
        "created_ts", "batch_id",
    )
)

df_cust_val.write.format("delta").mode("overwrite") \
    .partitionBy("region","custody_date").saveAsTable(TARGET_CUST)
print(f"✓  silver_custody_validation: {spark.table(TARGET_CUST).count():,} rows")

# COMMAND ----------

print(f"\n✅  All operational Silver tables complete | mode={pipeline_mode}")
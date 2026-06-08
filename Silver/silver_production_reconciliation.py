# Databricks notebook source
# MAGIC %md
# MAGIC # Eagle Eye — Oil & Gas | Silver: Production Reconciliation
# MAGIC **Notebook:** `silver/silver_production_reconciliation`
# MAGIC
# MAGIC Reconciles SCADA wellhead production against ERP postings.
# MAGIC Controlled by the `pipeline_mode` widget:
# MAGIC - **clean** → v2.7.0: correct shrinkage, correct inventory
# MAGIC - **buggy** → v2.7.1: shrinkage double-applied, closing inventory sign reversed
# MAGIC
# MAGIC | Order | 7 | Input | bronze_scada_production, bronze_custody_transfer |
# MAGIC |---|---|---|---|
# MAGIC | Output | silver_production_reconciliation | Demo | variance_pct = 13.72% (buggy) |

# COMMAND ----------

# MAGIC %md ## Setup

# COMMAND ----------

dbutils.widgets.dropdown("pipeline_mode", "clean", ["clean", "buggy"],
                         "Pipeline Mode (clean=v2.7.0 / buggy=v2.7.1)")

pipeline_mode = dbutils.widgets.get("pipeline_mode")

CATALOG = "`eagleeye-uc`"
BRONZE  = f"{CATALOG}.oil_gas_bronze"
SILVER  = f"{CATALOG}.oil_gas_silver"

VERSION_CLEAN = "v2.7.0"
VERSION_BUG   = "v2.7.1"

DEMO_WELL  = "WELL_948275"
DEMO_BATCH = "BATCH_78452"
DEMO_DATE  = "2025-02-14"

pipeline_version = VERSION_BUG if pipeline_mode == "buggy" else VERSION_CLEAN
BATCH_ID = f"BATCH-SLV-RECON-{pipeline_version}"

print(f"Pipeline mode    : {pipeline_mode}")
print(f"Pipeline version : {pipeline_version}")

import hashlib
from datetime import datetime, timezone
from pyspark.sql import functions as F, Window
from pyspark.sql.types import DecimalType, BooleanType

# COMMAND ----------

# MAGIC %md ## 1. Aggregate SCADA to daily production per well

# COMMAND ----------

df_scada = (
    spark.table(f"{BRONZE}.bronze_scada_production")
    .filter(F.col("sensor_status") == "ACTIVE")
    .groupBy("well_id", "asset_id", "region", "production_date")
    .agg(
        F.sum("oil_rate_bpd").alias("gross_production_bbls"),
        F.avg("bsw_pct").alias("avg_bsw_pct"),
    )
)

print(f"SCADA daily aggregations: {df_scada.count():,}")

# COMMAND ----------

# MAGIC %md ## 2. Pull ERP-equivalent from custody transfer (approved records = ground truth)

# COMMAND ----------

df_erp = (
    spark.table(f"{BRONZE}.bronze_custody_transfer")
    .groupBy("batch_id_custody", F.col("transfer_date").alias("erp_date"))
    .agg(
        F.sum("net_volume_bbls").alias("erp_posted_volume_bbls"),
        F.first("approved_by").alias("approved_by"),
        F.first("approval_ts").alias("approval_ts"),
    )
)

# COMMAND ----------

# MAGIC %md ## 3. Join and compute shrinkage

# COMMAND ----------

# Simplified: one custody batch per well per day for demo
# In production this join uses a well-to-batch mapping table
df_base = (
    df_scada
    # Attach a dummy batch for non-demo wells; DEMO_WELL gets DEMO_BATCH
    .withColumn("batch_id_custody",
        F.when(F.col("well_id") == DEMO_WELL, F.lit(DEMO_BATCH))
         .otherwise(F.concat(F.lit("BATCH_"), F.crc32(F.concat_ws("-", F.col("well_id"), F.col("production_date").cast("string"))).cast("string")))
    )
    .join(df_erp, on="batch_id_custody", how="left")
    .withColumn("erp_posted_volume_bbls",
        F.coalesce(F.col("erp_posted_volume_bbls"), F.col("gross_production_bbls") * F.lit(0.9562))
    )
    .withColumn("approved_by",  F.coalesce(F.col("approved_by"), F.lit(None).cast("string")))
    .withColumn("approval_ts",  F.coalesce(F.col("approval_ts"), F.lit(None).cast("timestamp")))
)

# COMMAND ----------

# MAGIC %md ## 4. Apply transformation logic — clean vs buggy
# MAGIC
# MAGIC **v2.7.0 (clean):** `adjusted_net = gross × shrinkage_factor` (applied once)
# MAGIC
# MAGIC **v2.7.1 (BUG):** `adjusted_net = gross × shrinkage_factor × shrinkage_factor` (doubled!)

# COMMAND ----------

df_with_factor = df_base.withColumn(
    "shrinkage_factor",
    F.lit(1.0) - (F.col("avg_bsw_pct") / F.lit(100.0)) - F.lit(0.0038)  # vapour correction
)

if pipeline_mode == "buggy":
    print("⚠  BUGGY v2.7.1 — shrinkage factor will be applied TWICE")
    df_transformed = df_with_factor.withColumn(
        "adjusted_net_volume",
        F.col("gross_production_bbls")
        * F.col("shrinkage_factor")
        * F.col("shrinkage_factor")   # ← BUG: double-applied
    )
else:
    print("✓  Clean v2.7.0 — correct shrinkage (applied once)")
    df_transformed = df_with_factor.withColumn(
        "adjusted_net_volume",
        F.col("gross_production_bbls") * F.col("shrinkage_factor")  # ← CORRECT
    )

# COMMAND ----------

# MAGIC %md ## 5. Compute reconciliation metrics and DQ score

# COMMAND ----------

PROCESSED_TS = datetime.now(timezone.utc)

df_metrics = (
    df_transformed
    .withColumn("reconciliation_variance_bbls",
        F.col("adjusted_net_volume") - F.col("erp_posted_volume_bbls")
    )
    .withColumn("variance_pct",
        F.when(F.col("erp_posted_volume_bbls") != 0,
            (F.col("reconciliation_variance_bbls") / F.col("erp_posted_volume_bbls") * 100)
        ).otherwise(F.lit(0.0))
    )
    .withColumn("reconciliation_status",
        F.when(F.abs(F.col("variance_pct")) <= 0.5,   "BALANCED")
         .when(F.abs(F.col("variance_pct")) <= 2.0,   "MINOR")
         .when(F.abs(F.col("variance_pct")) <= 5.0,   "MAJOR")
         .otherwise("CRITICAL")
    )
    # Post-approval modification: buggy reprocess after Finance approved BATCH_78452
    .withColumn("post_approval_modified",
        F.when(
            (F.col("batch_id_custody") == DEMO_BATCH) & F.lit(pipeline_mode == "buggy"),
            F.lit(True)
        ).otherwise(F.lit(False))
    )
    # DQ score: start at 100, deduct for reconciliation variance and immutability breach
    .withColumn("_penalty_recon",
        F.when(F.abs(F.col("variance_pct")) > 2.0, F.lit(22.0)).otherwise(F.lit(0.0))
    )
    .withColumn("_penalty_immut",
        F.when(F.col("post_approval_modified"), F.lit(20.0)).otherwise(F.lit(0.0))
    )
    .withColumn("dq_score",
        F.greatest(
            (F.lit(100.0) - F.col("_penalty_recon") - F.col("_penalty_immut")).cast(DecimalType(5,2)),
            F.lit(0.0).cast(DecimalType(5,2))
        )
    )
)

# COMMAND ----------

# MAGIC %md ## 6. Build final Silver record

# COMMAND ----------

df_final = (
    df_metrics
    .withColumn("recon_id",
        F.sha2(F.concat_ws("|", F.col("well_id"), F.col("batch_id_custody"),
               F.col("production_date").cast("string")), 256)
    )
    .withColumn("pipeline_version", F.lit(pipeline_version))
    .withColumn("created_ts",       F.current_timestamp())
    .withColumn("updated_ts",       F.current_timestamp())
    .withColumn("batch_id",         F.lit(BATCH_ID))
    .select(
        "recon_id", "well_id", "asset_id", "batch_id_custody", F.col("production_date").alias("reconciliation_date"),
        F.col("gross_production_bbls").cast(DecimalType(14,4)),
        F.col("shrinkage_factor").cast(DecimalType(10,6)),
        F.col("adjusted_net_volume").cast(DecimalType(14,4)),
        F.col("erp_posted_volume_bbls").cast(DecimalType(14,4)).alias("allocated_volume_bbls"),
        F.col("erp_posted_volume_bbls").cast(DecimalType(14,4)),
        F.col("reconciliation_variance_bbls").cast(DecimalType(14,4)),
        F.col("variance_pct").cast(DecimalType(10,6)),
        "reconciliation_status", "pipeline_version",
        "approved_by", "approval_ts", "post_approval_modified",
        F.col("dq_score").cast(DecimalType(5,2)),
        "region", "created_ts", "updated_ts", "batch_id",
    )
)

# COMMAND ----------

# MAGIC %md ## 7. Write (MERGE for idempotency)

# COMMAND ----------

TARGET = f"{SILVER}.silver_production_reconciliation"

from delta.tables import DeltaTable

try:
    dt = DeltaTable.forName(spark, TARGET)
    (
        dt.alias("t")
        .merge(df_final.alias("s"),
               "t.well_id = s.well_id AND t.batch_id_custody = s.batch_id_custody "
               "AND t.reconciliation_date = s.reconciliation_date")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print("MERGE complete.")
except Exception:
    df_final.write.format("delta").mode("overwrite") \
            .partitionBy("region","reconciliation_date").saveAsTable(TARGET)
    print("Overwrite complete (first load).")

total = spark.table(TARGET).count()
print(f"\n✅  silver_production_reconciliation — {total:,} rows | mode={pipeline_mode}")

# COMMAND ----------

# MAGIC %md ## 8. Verify demo record

# COMMAND ----------

spark.sql(f"""
SELECT well_id, batch_id_custody, reconciliation_date,
       ROUND(gross_production_bbls,2)         AS gross,
       ROUND(shrinkage_factor,6)               AS shrinkage,
       ROUND(adjusted_net_volume,2)            AS net_adj,
       ROUND(erp_posted_volume_bbls,2)         AS erp_posted,
       ROUND(reconciliation_variance_bbls,2)   AS variance_bbls,
       ROUND(variance_pct,4)                   AS variance_pct,
       reconciliation_status,
       ROUND(dq_score,2)                       AS dq_score,
       pipeline_version, post_approval_modified
FROM {TARGET}
WHERE well_id = '{DEMO_WELL}'
  AND reconciliation_date = '{DEMO_DATE}'
""").show(truncate=False)
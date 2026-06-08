# Databricks notebook source
# MAGIC %md
# MAGIC # Eagle Eye — Oil & Gas | Gold Layer Aggregations
# MAGIC **Notebook:** `gold/gold_aggregations`
# MAGIC
# MAGIC Builds all three Gold tables from Silver in one notebook:
# MAGIC 1. `gold_production_integrity` — per-well executive dashboard feed
# MAGIC 2. `gold_operational_kpis` — regional KPI rollup
# MAGIC 3. `gold_revenue_summary` — revenue integrity vs ERP
# MAGIC
# MAGIC In **buggy** mode the failing WELL_948275 record shows:
# MAGIC `production_variance_pct = 13.72%` · `dq_composite_score = 13.0` · `post_approval_modified = TRUE`
# MAGIC
# MAGIC | Order | 9 | Widget | pipeline_mode |
# MAGIC |---|---|---|---|

# COMMAND ----------

dbutils.widgets.dropdown("pipeline_mode", "clean", ["clean", "buggy"], "Pipeline Mode")
pipeline_mode = dbutils.widgets.get("pipeline_mode")

CATALOG = "`eagleeye-uc`"
SILVER  = f"{CATALOG}.oil_gas_silver"
GOLD    = f"{CATALOG}.oil_gas_gold"

PIPELINE_VERSION = "v2.7.1" if pipeline_mode == "buggy" else "v2.7.0"
RUN_ID = f"RUN-GOLD-{PIPELINE_VERSION}-{__import__('datetime').datetime.utcnow().strftime('%Y%m%d%H%M%S')}"

DEMO_WELL  = "WELL_948275"
DEMO_DATE  = "2025-02-14"

# DQ deductions (same as implementation guide)
DQ_DEDUCT_RECON  = 22.0   # SDQ-PROD-002
DQ_DEDUCT_REV    = 18.0   # SDQ-REV-001
DQ_DEDUCT_IMMUT  = 20.0   # SDQ-IMM-001
DQ_DEDUCT_ENV    = 12.0   # SDQ-ENV-001
DQ_DEDUCT_TS     = 15.0   # SDQ-TS-001

from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, BooleanType
from delta.tables import DeltaTable

print(f"Pipeline mode    : {pipeline_mode} ({PIPELINE_VERSION})")
print(f"Run ID           : {RUN_ID}")

# ══════════════════════════════════════════════════════════════════════════════

# COMMAND ----------

# MAGIC %md ## Gold 1 — gold_production_integrity

# COMMAND ----------

TARGET_INT = f"{GOLD}.gold_production_integrity"

df_recon = spark.table(f"{SILVER}.silver_production_reconciliation")
df_ref_inv = spark.table(f"{SILVER}.silver_refinery_inventory")

# Join production recon with refinery inventory by region/date
df_inv_summary = (
    df_ref_inv
    .groupBy("region", F.col("inventory_date").alias("report_date"))
    .agg(
        F.avg("closing_inventory_bbls").cast(DecimalType(14,4)).alias("closing_inventory_bbls"),
        F.avg("mass_balance_variance_pct").cast(DecimalType(10,6)).alias("inventory_variance_pct"),
    )
)

df_integrity = (
    df_recon
    .withColumnRenamed("reconciliation_date", "report_date")
    .join(df_inv_summary, on=["region","report_date"], how="left")
    .fillna({"closing_inventory_bbls": 0.0, "inventory_variance_pct": 0.0})
)

# Revenue at risk: variance_bbls × WTI price proxy ($79.40)
WTI_PRICE = 79.40

# Composite DQ score
df_gold_int = (
    df_integrity
    .withColumn("_p_recon",
        F.when(F.abs(F.col("variance_pct")) > 2.0,  F.lit(DQ_DEDUCT_RECON)).otherwise(F.lit(0.0))
    )
    .withColumn("_p_immut",
        F.when(F.col("post_approval_modified"),       F.lit(DQ_DEDUCT_IMMUT)).otherwise(F.lit(0.0))
    )
    .withColumn("_p_env",   F.lit(0.0))   # placeholder — set by DQ Guardian in full platform
    .withColumn("_p_ts",
        F.when(F.col("post_approval_modified"),       F.lit(DQ_DEDUCT_TS)).otherwise(F.lit(0.0))
    )
    .withColumn("dq_composite_score",
        F.greatest(
            (F.lit(100.0) - F.col("_p_recon") - F.col("_p_immut") - F.col("_p_env") - F.col("_p_ts"))
            .cast(DecimalType(5,2)),
            F.lit(0.0).cast(DecimalType(5,2))
        )
    )
    .withColumn("anomaly_flag",
        (F.abs(F.col("variance_pct")) > 5.0) | F.col("post_approval_modified")
    )
    .withColumn("production_status",
        F.when(F.abs(F.col("variance_pct")) <= 0.5,   "CLEAN")
         .when(F.abs(F.col("variance_pct")) <= 2.0,   "MINOR")
         .when(F.abs(F.col("variance_pct")) <= 5.0,   "ALERT")
         .otherwise("CRITICAL")
    )
    .withColumn("revenue_at_risk_usd",
        (F.abs(F.col("reconciliation_variance_bbls")) * F.lit(WTI_PRICE))
        .cast(DecimalType(16,2))
    )
    .withColumn("integrity_key",
        F.sha2(F.concat_ws("|", F.col("well_id"), F.col("report_date").cast("string")), 256)
    )
    .withColumn("pipeline_version", F.lit(PIPELINE_VERSION))
    .withColumn("pipeline_run_id",  F.lit(RUN_ID))
    .withColumn("last_refresh_ts",  F.current_timestamp())
    .select(
        "integrity_key", "well_id", "asset_id", "region", "report_date",
        F.col("gross_production_bbls").cast(DecimalType(14,4)),
        F.col("adjusted_net_volume").cast(DecimalType(14,4)).alias("net_production_bbls"),
        F.col("erp_posted_volume_bbls").cast(DecimalType(14,4)),
        F.col("variance_pct").cast(DecimalType(10,6)).alias("production_variance_pct"),
        "production_status",
        F.col("closing_inventory_bbls").cast(DecimalType(14,4)),
        F.col("inventory_variance_pct").cast(DecimalType(10,6)),
        "revenue_at_risk_usd",
        "dq_composite_score", "anomaly_flag", "post_approval_modified",
        "pipeline_version", "pipeline_run_id", "last_refresh_ts",
    )
)

df_gold_int.write.format("delta").mode("overwrite") \
    .partitionBy("region","report_date").saveAsTable(TARGET_INT)
print(f"✓  gold_production_integrity: {spark.table(TARGET_INT).count():,} rows")

# ══════════════════════════════════════════════════════════════════════════════

# COMMAND ----------

# MAGIC %md ## Gold 2 — gold_operational_kpis

# COMMAND ----------

TARGET_KPI = f"{GOLD}.gold_operational_kpis"

df_pipe = spark.table(f"{SILVER}.silver_pipeline_balance")

df_pipe_kpi = (
    df_pipe
    .groupBy("region", F.col("balance_date").alias("report_date"))
    .agg(
        F.avg("ufc_pct").cast(DecimalType(10,6)).alias("pipeline_loss_pct"),
    )
)

df_ref_kpi = (
    spark.table(f"{SILVER}.silver_refinery_inventory")
    .groupBy("region", F.col("inventory_date").alias("report_date"))
    .agg(
        F.avg("mass_balance_variance_pct").cast(DecimalType(10,6)).alias("refinery_imbalance_pct"),
    )
)

df_prod_kpi = (
    df_gold_int
    .groupBy("region", "report_date")
    .agg(
        F.sum("gross_production_bbls").cast(DecimalType(16,4)).alias("total_gross_production"),
        F.sum("net_production_bbls").cast(DecimalType(16,4)).alias("total_net_production"),
        F.avg("production_variance_pct").cast(DecimalType(10,6)).alias("production_variance_pct"),
        F.avg("inventory_variance_pct").cast(DecimalType(10,6)).alias("inventory_accuracy_pct"),
        F.avg("dq_composite_score").cast(DecimalType(5,2)).alias("avg_dq_score"),
        F.sum(F.col("anomaly_flag").cast("int")).cast(IntegerType()).alias("wells_with_alerts"),
        F.sum(F.col("post_approval_modified").cast("int")).cast(IntegerType()).alias("contract_breaches"),
        F.sum("revenue_at_risk_usd").cast(DecimalType(18,2)).alias("total_revenue_usd"),
        F.avg("production_variance_pct").cast(DecimalType(10,6)).alias("revenue_variance_pct"),
    )
)

df_kpi = (
    df_prod_kpi
    .join(df_pipe_kpi, on=["region","report_date"], how="left")
    .join(df_ref_kpi,  on=["region","report_date"], how="left")
    .fillna({"pipeline_loss_pct": 0.0, "refinery_imbalance_pct": 0.0})
    .withColumn("kpi_key",
        F.sha2(F.concat_ws("|", F.col("region"), F.col("report_date").cast("string")), 256)
    )
    .withColumn("asset_id",       F.lit(None).cast("string"))
    .withColumn("pipeline_run_id",F.lit(RUN_ID))
    .withColumn("created_ts",     F.current_timestamp())
    .select(
        "kpi_key", "report_date", "region", "asset_id",
        "total_gross_production", "total_net_production",
        "production_variance_pct", "pipeline_loss_pct",
        "refinery_imbalance_pct", "inventory_accuracy_pct",
        "avg_dq_score", "wells_with_alerts", "contract_breaches",
        "total_revenue_usd", "revenue_variance_pct",
        "pipeline_run_id", "created_ts",
    )
)

df_kpi.write.format("delta").mode("overwrite") \
    .partitionBy("region","report_date").saveAsTable(TARGET_KPI)
print(f"✓  gold_operational_kpis: {spark.table(TARGET_KPI).count():,} rows")

# ══════════════════════════════════════════════════════════════════════════════

# COMMAND ----------

# MAGIC %md ## Gold 3 — gold_revenue_summary

# COMMAND ----------

TARGET_REV = f"{GOLD}.gold_revenue_summary"

# Revenue integrity: production-based revenue vs ERP-posted revenue
df_rev = (
    df_recon
    .join(
        spark.table(f"{SILVER}.silver_custody_validation")
        .select("batch_id_custody", F.col("custody_date"), "settlement_value_usd"),
        on="batch_id_custody", how="left"
    )
    .withColumn("settlement_price_usd_bbl",
        F.when(
            F.col("erp_posted_volume_bbls") > 0,
            (F.coalesce(F.col("settlement_value_usd"), F.lit(0)) /
             F.col("erp_posted_volume_bbls"))
        ).otherwise(F.lit(79.40))
        .cast(DecimalType(12,4))
    )
    .withColumn("revenue_production_usd",
        (F.col("adjusted_net_volume") * F.col("settlement_price_usd_bbl")).cast(DecimalType(16,2))
    )
    .withColumn("revenue_erp_usd",
        (F.col("erp_posted_volume_bbls") * F.col("settlement_price_usd_bbl")).cast(DecimalType(16,2))
    )
    .withColumn("revenue_variance_usd",
        (F.col("revenue_production_usd") - F.col("revenue_erp_usd")).cast(DecimalType(16,2))
    )
    .withColumn("revenue_variance_pct",
        F.when(F.col("revenue_erp_usd") != 0,
            (F.col("revenue_variance_usd") / F.abs(F.col("revenue_erp_usd")) * 100)
        ).otherwise(F.lit(0.0))
        .cast(DecimalType(10,6))
    )
    .withColumn("revenue_status",
        F.when(F.abs(F.col("revenue_variance_pct")) <= 2.0,  "CLEAN")
         .when(F.abs(F.col("revenue_variance_pct")) <= 5.0,  "ALERT")
         .otherwise("CRITICAL")
    )
    # DQ for revenue record
    .withColumn("_p_rev",
        F.when(F.abs(F.col("revenue_variance_pct")) > 5.0, F.lit(DQ_DEDUCT_REV)).otherwise(F.lit(0.0))
    )
    .withColumn("_p_immut_rev",
        F.when(F.col("post_approval_modified"), F.lit(DQ_DEDUCT_IMMUT)).otherwise(F.lit(0.0))
    )
    .withColumn("dq_score",
        F.greatest(
            (F.lit(100.0) - F.col("_p_rev") - F.col("_p_immut_rev")).cast(DecimalType(5,2)),
            F.lit(0.0).cast(DecimalType(5,2))
        )
    )
    .withColumn("audit_id",
        F.sha2(F.concat_ws("|", F.col("well_id"), F.col("batch_id_custody"),
               F.col("reconciliation_date").cast("string")), 256)
    )
    .withColumn("pipeline_run_id", F.lit(RUN_ID))
    .withColumn("created_ts",  F.current_timestamp())
    .withColumn("updated_ts",  F.current_timestamp())
    .select(
        "audit_id", "well_id", "batch_id_custody", "region",
        F.col("reconciliation_date").alias("transaction_date"),
        F.col("adjusted_net_volume").cast(DecimalType(14,4)).alias("net_production_bbls"),
        F.col("erp_posted_volume_bbls").cast(DecimalType(14,4)).alias("erp_posted_bbls"),
        F.col("reconciliation_variance_bbls").cast(DecimalType(14,4)).alias("volume_variance_bbls"),
        "settlement_price_usd_bbl",
        "revenue_production_usd", "revenue_erp_usd",
        "revenue_variance_usd", "revenue_variance_pct", "revenue_status",
        "approved_by", "approval_ts", "post_approval_modified",
        "dq_score", "pipeline_run_id", "created_ts", "updated_ts",
    )
)

df_rev.write.format("delta").mode("overwrite") \
    .partitionBy("region","transaction_date").saveAsTable(TARGET_REV)
print(f"✓  gold_revenue_summary: {spark.table(TARGET_REV).count():,} rows")

# ══════════════════════════════════════════════════════════════════════════════

# COMMAND ----------

# MAGIC %md ## Demo Validation

# COMMAND ----------

print(f"\n{'='*60}")
print(f"DEMO RECORD SUMMARY — {DEMO_WELL} / {DEMO_DATE}")
print(f"Pipeline mode: {pipeline_mode} ({PIPELINE_VERSION})")
print(f"{'='*60}")

spark.sql(f"""
SELECT
  well_id, report_date,
  ROUND(gross_production_bbls,2)    AS gross_bbls,
  ROUND(net_production_bbls,2)      AS net_bbls,
  ROUND(erp_posted_volume_bbls,2)   AS erp_bbls,
  ROUND(production_variance_pct,4)  AS variance_pct,
  production_status,
  ROUND(revenue_at_risk_usd,2)      AS revenue_at_risk,
  ROUND(dq_composite_score,2)       AS dq_score,
  anomaly_flag,
  post_approval_modified,
  pipeline_version
FROM {TARGET_INT}
WHERE well_id = '{DEMO_WELL}'
  AND report_date = '{DEMO_DATE}'
""").show(truncate=False)

spark.sql(f"""
SELECT region, report_date,
  ROUND(total_gross_production,2)  AS gross_prod,
  ROUND(production_variance_pct,4) AS prod_var_pct,
  ROUND(pipeline_loss_pct,6)       AS ufc_pct,
  ROUND(refinery_imbalance_pct,4)  AS refinery_var_pct,
  ROUND(avg_dq_score,2)            AS avg_dq,
  wells_with_alerts,
  contract_breaches
FROM {TARGET_KPI}
WHERE report_date = '{DEMO_DATE}'
ORDER BY wells_with_alerts DESC
""").show(truncate=False)

print(f"\n✅  All Gold tables complete | mode={pipeline_mode}")

# COMMAND ----------


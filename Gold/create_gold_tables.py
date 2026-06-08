# Databricks notebook source
# MAGIC %md
# MAGIC # Eagle Eye — Oil & Gas | Create Gold Tables
# MAGIC **Catalog:** `eagleeye-uc` | **Schema:** `oil_gas_gold`
# MAGIC
# MAGIC | Order | 3 — after create_silver_tables |
# MAGIC |---|---|
# MAGIC | Output | 3 Gold Delta tables |

# COMMAND ----------

CATALOG = "eagleeye-uc"
GOLD    = f"`{CATALOG}`.oil_gas_gold"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")
print(f"Schema ready: {GOLD}")

# COMMAND ----------

# MAGIC %md ## gold_production_integrity
# MAGIC Executive production integrity dashboard per well/date.
# MAGIC Primary Eagle Eye demo entry point.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD}.gold_production_integrity (
  integrity_key              STRING         NOT NULL  COMMENT 'SHA-256 surrogate key',
  well_id                    STRING         NOT NULL,
  asset_id                   STRING         NOT NULL,
  region                     STRING         NOT NULL,
  report_date                DATE           NOT NULL,
  gross_production_bbls      DECIMAL(14,4)  NOT NULL,
  net_production_bbls        DECIMAL(14,4)  NOT NULL,
  erp_posted_volume_bbls     DECIMAL(14,4)  NOT NULL,
  production_variance_pct    DECIMAL(10,6)  NOT NULL  COMMENT 'Key demo metric — 13.72% when buggy',
  production_status          STRING         NOT NULL  COMMENT 'CLEAN | MINOR | ALERT | CRITICAL',
  closing_inventory_bbls     DECIMAL(14,4)  NOT NULL,
  inventory_variance_pct     DECIMAL(10,6)  NOT NULL,
  revenue_at_risk_usd        DECIMAL(16,2)  NOT NULL,
  dq_composite_score         DECIMAL(5,2)   NOT NULL  COMMENT '97.0 clean → 13.0 buggy',
  anomaly_flag               BOOLEAN        NOT NULL,
  post_approval_modified     BOOLEAN        NOT NULL,
  pipeline_version           STRING         NOT NULL,
  pipeline_run_id            STRING         NOT NULL,
  last_refresh_ts            TIMESTAMP      NOT NULL,
  CONSTRAINT pk_prod_integrity PRIMARY KEY (well_id, report_date)
)
USING DELTA
PARTITIONED BY (region, report_date)
TBLPROPERTIES (
  'delta.autoOptimize.autoCompact' = 'true',
  'compliance.sox_relevant'        = 'true',
  'quality.layer'                  = 'gold'
)
COMMENT 'Gold — production integrity KPIs for Eagle Eye demo dashboard'
""")
print(f"✓  {GOLD}.gold_production_integrity")

# COMMAND ----------

# MAGIC %md ## gold_operational_kpis
# MAGIC Regional / asset operational KPI rollup.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD}.gold_operational_kpis (
  kpi_key                 STRING         NOT NULL,
  report_date             DATE           NOT NULL,
  region                  STRING         NOT NULL,
  asset_id                STRING,
  total_gross_production  DECIMAL(16,4)  NOT NULL  COMMENT 'Total gross production (bbls)',
  total_net_production    DECIMAL(16,4)  NOT NULL  COMMENT 'Total net production after shrinkage',
  production_variance_pct DECIMAL(10,6)  NOT NULL  COMMENT 'Avg production reconciliation variance',
  pipeline_loss_pct       DECIMAL(10,6)  NOT NULL  COMMENT 'Unaccounted-for crude %',
  refinery_imbalance_pct  DECIMAL(10,6)  NOT NULL  COMMENT 'Refinery mass balance imbalance %',
  inventory_accuracy_pct  DECIMAL(10,6)  NOT NULL  COMMENT 'Inventory match to ERP (%)',
  avg_dq_score            DECIMAL(5,2)   NOT NULL,
  wells_with_alerts       INTEGER        NOT NULL,
  contract_breaches       INTEGER        NOT NULL,
  total_revenue_usd       DECIMAL(18,2)  NOT NULL,
  revenue_variance_pct    DECIMAL(10,6)  NOT NULL,
  pipeline_run_id         STRING         NOT NULL,
  created_ts              TIMESTAMP      NOT NULL,
  CONSTRAINT pk_ops_kpis PRIMARY KEY (region, report_date)
)
USING DELTA
PARTITIONED BY (region, report_date)
TBLPROPERTIES ('quality.layer' = 'gold')
COMMENT 'Gold — regional operational KPI rollup'
""")
print(f"✓  {GOLD}.gold_operational_kpis")

# COMMAND ----------

# MAGIC %md ## gold_revenue_summary
# MAGIC Revenue integrity: production volumes vs ERP financial postings.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD}.gold_revenue_summary (
  audit_id                  STRING         NOT NULL,
  well_id                   STRING         NOT NULL,
  batch_id_custody          STRING         NOT NULL,
  region                    STRING         NOT NULL,
  transaction_date          DATE           NOT NULL,
  net_production_bbls       DECIMAL(14,4)  NOT NULL,
  erp_posted_bbls           DECIMAL(14,4)  NOT NULL,
  volume_variance_bbls      DECIMAL(14,4)  NOT NULL,
  settlement_price_usd_bbl  DECIMAL(12,4)  NOT NULL,
  revenue_production_usd    DECIMAL(16,2)  NOT NULL,
  revenue_erp_usd           DECIMAL(16,2)  NOT NULL,
  revenue_variance_usd      DECIMAL(16,2)  NOT NULL  COMMENT 'Negative = revenue leakage',
  revenue_variance_pct      DECIMAL(10,6)  NOT NULL,
  revenue_status            STRING         NOT NULL  COMMENT 'CLEAN | ALERT | CRITICAL',
  approved_by               STRING,
  approval_ts               TIMESTAMP,
  post_approval_modified    BOOLEAN        NOT NULL,
  dq_score                  DECIMAL(5,2)   NOT NULL,
  pipeline_run_id           STRING         NOT NULL,
  created_ts                TIMESTAMP      NOT NULL,
  updated_ts                TIMESTAMP      NOT NULL,
  CONSTRAINT pk_rev_summary PRIMARY KEY (well_id, batch_id_custody, transaction_date)
)
USING DELTA
PARTITIONED BY (region, transaction_date)
TBLPROPERTIES (
  'compliance.sox_relevant' = 'true',
  'quality.layer'           = 'gold'
)
COMMENT 'Gold — revenue integrity and settlement reconciliation'
""")
print(f"✓  {GOLD}.gold_revenue_summary")

# COMMAND ----------

print("\n✅  All Gold tables created successfully.")
spark.sql(f"SHOW TABLES IN {GOLD}").show()

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES;

# COMMAND ----------

display(
    spark.sql("""
    SELECT * 
    FROM `eagleeye-uc`.oil_gas_gold.gold_revenue_summary
    """)
)

# COMMAND ----------

spark.sql("""
DESCRIBE DETAIL `eagleeye-uc`.oil_gas_gold.gold_revenue_summary
""").display()

# COMMAND ----------

spark.sql("""
DESCRIBE DETAIL `eagleeye-uc`.oil_gas_gold.gold_revenue_summary
""").select("location").show(truncate=False)

# COMMAND ----------

dbutils.fs.ls("abfss://eagleeyehub@ctstoragedodqeagleeye.dfs.core.windows.net/__unitystorage/catalogs/9957df36-bcf6-486f-b4b7-16c1f0932da1/tables/7278490a-dc69-4207-b376-5e476b6970df")

# COMMAND ----------

display(
    spark.table("`eagleeye-uc`.oil_gas_gold.gold_revenue_summary")
)

# COMMAND ----------

display(
    spark.table("`eagleeye-uc`.oil_gas_gold.gold_revenue_summary")
)

# COMMAND ----------

spark.sql("""
DESCRIBE DETAIL `eagleeye-uc`.oil_gas_gold.gold_revenue_summary
""").display()

# COMMAND ----------

spark.sql("DESCRIBE HISTORY `eagleeye-uc`.oil_gas_gold.gold_revenue_summary")

# COMMAND ----------

history_df = spark.sql("""
DESCRIBE HISTORY `eagleeye-uc`.oil_gas_gold.gold_revenue_summary
""")

# COMMAND ----------

display(history_df)

# COMMAND ----------

history_df = spark.sql("""
DESCRIBE HISTORY `eagleeye-uc`.oil_gas_gold.gold_revenue_summary
""")

display(history_df)
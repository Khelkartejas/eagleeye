# Databricks notebook source
# MAGIC %md
# MAGIC # Eagle Eye — Oil & Gas | Create Silver Tables
# MAGIC **Catalog:** `eagleeye-uc` | **Schema:** `oil_gas_silver`
# MAGIC
# MAGIC | Order | 2 — after create_bronze_tables |
# MAGIC |---|---|
# MAGIC | Output | 4 Silver Delta tables |

# COMMAND ----------

CATALOG = "eagleeye-uc"
SILVER  = f"`{CATALOG}`.oil_gas_silver"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER}")
print(f"Schema ready: {SILVER}")

# COMMAND ----------

# MAGIC %md ## silver_production_reconciliation
# MAGIC Daily well-level production reconciliation: SCADA vs Allocation vs ERP.
# MAGIC **Key field:** `adjusted_net_volume` — contains the injected bug in v2.7.1.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER}.silver_production_reconciliation (
  recon_id                     STRING         NOT NULL  COMMENT 'SHA-256 surrogate key',
  well_id                      STRING         NOT NULL,
  asset_id                     STRING         NOT NULL,
  batch_id_custody             STRING         NOT NULL  COMMENT 'Linked custody batch',
  reconciliation_date          DATE           NOT NULL,
  gross_production_bbls        DECIMAL(14,4)  NOT NULL  COMMENT 'Raw SCADA cumulative production',
  shrinkage_factor             DECIMAL(10,6)  NOT NULL  COMMENT 'BS&W + vapour correction factor',
  adjusted_net_volume          DECIMAL(14,4)  NOT NULL  COMMENT 'BUG FIELD: double-applied in v2.7.1',
  allocated_volume_bbls        DECIMAL(14,4)  NOT NULL  COMMENT 'Production Accounting allocation',
  erp_posted_volume_bbls       DECIMAL(14,4)  NOT NULL  COMMENT 'SAP PP01 posting (ground truth)',
  reconciliation_variance_bbls DECIMAL(14,4)  NOT NULL  COMMENT 'adjusted_net - erp_posted',
  variance_pct                 DECIMAL(10,6)  NOT NULL,
  reconciliation_status        STRING         NOT NULL  COMMENT 'BALANCED | MINOR | MAJOR | CRITICAL',
  pipeline_version             STRING         NOT NULL  COMMENT 'ETL version (v2.7.0 clean / v2.7.1 bug)',
  approved_by                  STRING,
  approval_ts                  TIMESTAMP,
  post_approval_modified       BOOLEAN        NOT NULL,
  dq_score                     DECIMAL(5,2)   NOT NULL,
  region                       STRING         NOT NULL,
  created_ts                   TIMESTAMP      NOT NULL,
  updated_ts                   TIMESTAMP      NOT NULL,
  batch_id                     STRING         NOT NULL,
  CONSTRAINT pk_prod_recon PRIMARY KEY (well_id, batch_id_custody, reconciliation_date)
)
USING DELTA
PARTITIONED BY (region, reconciliation_date)
TBLPROPERTIES (
  'delta.enableChangeDataFeed'             = 'true',
  'delta.enableDeletionVectors'            = 'true',
  'compliance.sox_relevant'                = 'true',
  'compliance.immutability_after_approval' = 'true',
  'quality.layer'                          = 'silver'
)
COMMENT 'Silver — daily production reconciliation (SCADA vs Allocation vs ERP)'
""")
print(f"✓  {SILVER}.silver_production_reconciliation")

# COMMAND ----------

# MAGIC %md ## silver_pipeline_balance
# MAGIC Daily pipeline segment balance: injection vs delivery, UFC detection.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER}.silver_pipeline_balance (
  balance_id              STRING         NOT NULL,
  pipeline_id             STRING         NOT NULL,
  segment_id              STRING         NOT NULL,
  balance_date            DATE           NOT NULL,
  injected_volume_bbls    DECIMAL(14,4)  NOT NULL  COMMENT 'Total upstream injection',
  delivered_volume_bbls   DECIMAL(14,4)  NOT NULL  COMMENT 'Total downstream delivery',
  line_fill_bbls          DECIMAL(14,4)  NOT NULL  COMMENT 'Estimated linefill in-pipe',
  ufc_bbls                DECIMAL(14,4)  NOT NULL  COMMENT 'Unaccounted-for crude',
  ufc_pct                 DECIMAL(10,6)  NOT NULL  COMMENT 'UFC as % of throughput',
  balance_status          STRING         NOT NULL  COMMENT 'BALANCED | MINOR_LOSS | MAJOR_LOSS | LEAK_SUSPECT',
  leak_probability_score  DECIMAL(8,4)             COMMENT '0.0–1.0 ML-derived score',
  region                  STRING         NOT NULL,
  created_ts              TIMESTAMP      NOT NULL,
  batch_id                STRING         NOT NULL,
  CONSTRAINT pk_pipe_balance PRIMARY KEY (pipeline_id, segment_id, balance_date)
)
USING DELTA
PARTITIONED BY (region, balance_date)
TBLPROPERTIES ('quality.layer' = 'silver')
COMMENT 'Silver — pipeline daily balance and UFC detection'
""")
print(f"✓  {SILVER}.silver_pipeline_balance")

# COMMAND ----------

# MAGIC %md ## silver_refinery_inventory
# MAGIC Daily refinery mass balance per unit.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER}.silver_refinery_inventory (
  inventory_id              STRING         NOT NULL,
  refinery_id               STRING         NOT NULL,
  unit_id                   STRING         NOT NULL,
  inventory_date            DATE           NOT NULL,
  opening_inventory_bbls    DECIMAL(14,4)  NOT NULL,
  receipts_bbls             DECIMAL(14,4)  NOT NULL,
  intake_to_unit_bbls       DECIMAL(14,4)  NOT NULL,
  closing_inventory_bbls    DECIMAL(14,4)  NOT NULL  COMMENT 'BUG FIELD: sign reversed in v2.7.1',
  product_yield_bbls        DECIMAL(14,4)  NOT NULL,
  mass_balance_variance_pct DECIMAL(10,6)  NOT NULL,
  inventory_status          STRING         NOT NULL  COMMENT 'BALANCED | LOSS | GAIN | CRITICAL',
  pipeline_version          STRING         NOT NULL,
  region                    STRING         NOT NULL,
  created_ts                TIMESTAMP      NOT NULL,
  batch_id                  STRING         NOT NULL,
  CONSTRAINT pk_ref_inv PRIMARY KEY (refinery_id, unit_id, inventory_date)
)
USING DELTA
PARTITIONED BY (region, inventory_date)
TBLPROPERTIES ('quality.layer' = 'silver')
COMMENT 'Silver — refinery daily mass balance'
""")
print(f"✓  {SILVER}.silver_refinery_inventory")

# COMMAND ----------

# MAGIC %md ## silver_custody_validation
# MAGIC Cross-party custody transfer volume validation (ASTM tolerance checks).

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER}.silver_custody_validation (
  validation_id          STRING         NOT NULL,
  batch_id_custody       STRING         NOT NULL,
  bol_number             STRING         NOT NULL,
  custody_date           DATE           NOT NULL,
  sender_volume_bbls     DECIMAL(14,4)  NOT NULL,
  receiver_volume_bbls   DECIMAL(14,4)  NOT NULL,
  volume_variance_bbls   DECIMAL(14,4)  NOT NULL,
  variance_pct           DECIMAL(10,6)  NOT NULL,
  api_gravity_sender     DECIMAL(8,4),
  api_gravity_receiver   DECIMAL(8,4),
  quality_variance_flag  BOOLEAN        NOT NULL,
  settlement_value_usd   DECIMAL(16,2)  NOT NULL,
  validation_status      STRING         NOT NULL  COMMENT 'MATCHED | TOLERANCE | DISPUTED',
  dispute_reason         STRING,
  region                 STRING         NOT NULL,
  created_ts             TIMESTAMP      NOT NULL,
  batch_id               STRING         NOT NULL,
  CONSTRAINT pk_custody_val PRIMARY KEY (batch_id_custody, custody_date)
)
USING DELTA
PARTITIONED BY (region, custody_date)
TBLPROPERTIES (
  'compliance.sox_relevant' = 'true',
  'quality.layer'           = 'silver'
)
COMMENT 'Silver — custody transfer cross-party validation'
""")
print(f"✓  {SILVER}.silver_custody_validation")

# COMMAND ----------

print("\n✅  All Silver tables created successfully.")
spark.sql(f"SHOW TABLES IN {SILVER}").show()
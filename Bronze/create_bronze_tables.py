# Databricks notebook source
# MAGIC %md
# MAGIC # Eagle Eye — Oil & Gas | Create Bronze Tables
# MAGIC **Catalog:** `eagleeye-uc` | **Schema:** `oil_gas_bronze`
# MAGIC
# MAGIC Creates all Bronze Delta tables for the Oil & Gas demo.
# MAGIC Run once before synthetic data generation. Idempotent.
# MAGIC
# MAGIC | Order | 1 — run first |
# MAGIC |---|---|
# MAGIC | Output | 5 Bronze Delta tables |

# COMMAND ----------

CATALOG = "eagleeye-uc"
BRONZE  = f"`{CATALOG}`.oil_gas_bronze"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BRONZE}")
print(f"Schema ready: {BRONZE}")

# COMMAND ----------

# MAGIC %md ## bronze_scada_production
# MAGIC Raw wellhead telemetry from SCADA / PI Historian (5-second to daily aggregated).

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE}.bronze_scada_production (
  scada_event_id        STRING         NOT NULL  COMMENT 'Unique telemetry event ID',
  well_id               STRING         NOT NULL  COMMENT 'Well identifier  WELL_xxxxxx',
  asset_id              STRING         NOT NULL  COMMENT 'Lease / asset block',
  field_id              STRING         NOT NULL  COMMENT 'Oil field / formation',
  region                STRING         NOT NULL  COMMENT 'Operational region — partition key',
  sensor_type           STRING         NOT NULL  COMMENT 'WELLHEAD | SEPARATOR | FLOWLINE',
  gross_liquid_bpd      DECIMAL(12,4)  NOT NULL  COMMENT 'Gross liquid rate (bbl/day)',
  oil_rate_bpd          DECIMAL(12,4)  NOT NULL  COMMENT 'Oil rate (bbl/day)',
  gas_rate_mcfd         DECIMAL(12,4)            COMMENT 'Associated gas (Mscf/day)',
  water_rate_bpd        DECIMAL(12,4)            COMMENT 'Produced water (bbl/day)',
  wellhead_pressure_psi DECIMAL(10,2)  NOT NULL  COMMENT 'Tubing head pressure (PSI)',
  bsw_pct               DECIMAL(8,4)             COMMENT 'BS&W water cut (%)',
  api_gravity           DECIMAL(8,4)             COMMENT 'API gravity (degrees)',
  sensor_status         STRING         NOT NULL  COMMENT 'ACTIVE | FAULT | OFFLINE',
  production_date       DATE           NOT NULL  COMMENT 'Partition key',
  ingestion_ts          TIMESTAMP      NOT NULL,
  batch_id              STRING         NOT NULL,
  source_system         STRING         NOT NULL
)
USING DELTA
PARTITIONED BY (region, production_date)
TBLPROPERTIES (
  'delta.enableChangeDataFeed'       = 'true',
  'delta.autoOptimize.optimizeWrite' = 'true',
  'quality.layer'                    = 'bronze'
)
COMMENT 'Bronze — raw SCADA wellhead production telemetry'
""")
print(f"✓  {BRONZE}.bronze_scada_production")

# COMMAND ----------

# MAGIC %md ## bronze_pipeline_flow
# MAGIC AGA-certified custody-transfer flow meter events (60-min intervals).

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE}.bronze_pipeline_flow (
  flow_event_id         STRING         NOT NULL  COMMENT 'Unique meter event ID',
  meter_station_id      STRING         NOT NULL  COMMENT 'Metering station ID',
  pipeline_id           STRING         NOT NULL  COMMENT 'Pipeline asset',
  segment_id            STRING         NOT NULL  COMMENT 'Pipeline segment',
  batch_id_custody      STRING         NOT NULL  COMMENT 'Custody transfer batch — BATCH_xxxxxx',
  hydrocarbon_type      STRING         NOT NULL  COMMENT 'CRUDE_OIL | CONDENSATE | NGL',
  crude_grade           STRING                   COMMENT 'WTI | BRENT | EAGLE_FORD',
  flow_volume_bbls      DECIMAL(14,4)  NOT NULL  COMMENT 'Metered volume (barrels)',
  flow_direction        STRING         NOT NULL  COMMENT 'INJECT | RECEIVE',
  pressure_avg_psi      DECIMAL(10,2)  NOT NULL  COMMENT 'Average flowing pressure',
  temperature_avg_f     DECIMAL(8,2)   NOT NULL  COMMENT 'Average flowing temperature (°F)',
  meter_factor          DECIMAL(10,6)  NOT NULL  COMMENT 'AGA calibration factor',
  bsw_pct               DECIMAL(8,4)             COMMENT 'BS&W at meter',
  meter_status          STRING         NOT NULL  COMMENT 'GOOD | DEGRADED | SUSPECT',
  event_date            DATE           NOT NULL  COMMENT 'Partition key',
  region                STRING         NOT NULL,
  ingestion_ts          TIMESTAMP      NOT NULL,
  batch_id              STRING         NOT NULL,
  source_system         STRING         NOT NULL
)
USING DELTA
PARTITIONED BY (region, event_date)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', 'quality.layer' = 'bronze')
COMMENT 'Bronze — AGA pipeline flow meter events'
""")
print(f"✓  {BRONZE}.bronze_pipeline_flow")

# COMMAND ----------

# MAGIC %md ## bronze_refinery_operations
# MAGIC Refinery DCS process unit events — intake, yield, transfers.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE}.bronze_refinery_operations (
  refinery_event_id        STRING         NOT NULL,
  refinery_id              STRING         NOT NULL  COMMENT 'Refinery site — REFINERY-xx-xxx',
  unit_id                  STRING         NOT NULL  COMMENT 'Process unit: CDU-03, VDU-01',
  event_type               STRING         NOT NULL  COMMENT 'INTAKE | YIELD | TRANSFER | FLARE',
  crude_blend_code         STRING         NOT NULL  COMMENT 'Blend recipe',
  intake_volume_bbls       DECIMAL(14,4)            COMMENT 'Crude intake (barrels)',
  product_code             STRING                   COMMENT 'NAPHTHA | DIESEL | LPG | FUEL_OIL',
  product_volume_bbls      DECIMAL(14,4)            COMMENT 'Product yield (barrels)',
  yield_pct                DECIMAL(8,4)             COMMENT 'Yield as % of crude feed',
  unit_throughput_bpd      DECIMAL(12,4)  NOT NULL  COMMENT 'Unit rate (bpd)',
  feed_temperature_f       DECIMAL(8,2)   NOT NULL,
  energy_mmbtu             DECIMAL(12,4)            COMMENT 'Unit energy (MMBtu)',
  event_date               DATE           NOT NULL  COMMENT 'Partition key',
  region                   STRING         NOT NULL,
  ingestion_ts             TIMESTAMP      NOT NULL,
  batch_id                 STRING         NOT NULL,
  source_system            STRING         NOT NULL
)
USING DELTA
PARTITIONED BY (region, event_date)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', 'quality.layer' = 'bronze')
COMMENT 'Bronze — refinery DCS process unit events'
""")
print(f"✓  {BRONZE}.bronze_refinery_operations")

# COMMAND ----------

# MAGIC %md ## bronze_tank_inventory
# MAGIC Daily ATG/manual tank farm gauge readings.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE}.bronze_tank_inventory (
  tank_snapshot_id      STRING         NOT NULL,
  tank_id               STRING         NOT NULL  COMMENT 'Tank — TK-{{TERMINAL}}-{{NUM}}',
  terminal_id           STRING         NOT NULL,
  asset_id              STRING         NOT NULL,
  hydrocarbon_type      STRING         NOT NULL,
  crude_grade           STRING,
  gross_volume_bbls     DECIMAL(14,4)  NOT NULL  COMMENT 'Gross volume at 60°F',
  net_volume_bbls       DECIMAL(14,4)  NOT NULL  COMMENT 'Net after BS&W deduction',
  available_to_ship     DECIMAL(14,4)  NOT NULL  COMMENT 'Net minus minimum heel',
  water_cut_pct         DECIMAL(8,4)   NOT NULL,
  temperature_f         DECIMAL(8,2)   NOT NULL,
  api_gravity           DECIMAL(8,4),
  gauge_method          STRING         NOT NULL  COMMENT 'ATG | MANUAL | RADAR',
  gauge_certified       BOOLEAN        NOT NULL,
  snapshot_date         DATE           NOT NULL  COMMENT 'Partition key',
  region                STRING         NOT NULL,
  ingestion_ts          TIMESTAMP      NOT NULL,
  batch_id              STRING         NOT NULL,
  source_system         STRING         NOT NULL
)
USING DELTA
PARTITIONED BY (region, snapshot_date)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', 'quality.layer' = 'bronze')
COMMENT 'Bronze — tank farm daily inventory gauge readings'
""")
print(f"✓  {BRONZE}.bronze_tank_inventory")

# COMMAND ----------

# MAGIC %md ## bronze_custody_transfer
# MAGIC Legally-binding custody transfer events (Bill of Lading records).

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE}.bronze_custody_transfer (
  custody_event_id          STRING         NOT NULL,
  batch_id_custody          STRING         NOT NULL  COMMENT 'Transfer batch — BATCH_xxxxxx',
  bol_number                STRING         NOT NULL  COMMENT 'Bill of Lading reference',
  transfer_type             STRING         NOT NULL  COMMENT 'PIPELINE | TRUCK | VESSEL',
  from_terminal_id          STRING         NOT NULL,
  to_terminal_id            STRING         NOT NULL,
  seller_entity             STRING         NOT NULL,
  buyer_entity              STRING         NOT NULL,
  hydrocarbon_type          STRING         NOT NULL,
  crude_grade               STRING,
  gross_volume_bbls         DECIMAL(14,4)  NOT NULL,
  net_volume_bbls           DECIMAL(14,4)  NOT NULL,
  api_gravity               DECIMAL(8,4)   NOT NULL,
  sulfur_content_pct        DECIMAL(8,4)   NOT NULL,
  settlement_price_usd_bbl  DECIMAL(12,4)  NOT NULL,
  total_value_usd           DECIMAL(16,2)  NOT NULL,
  transfer_date             DATE           NOT NULL  COMMENT 'Partition key',
  approved_by               STRING,
  approval_ts               TIMESTAMP,
  region                    STRING         NOT NULL,
  ingestion_ts              TIMESTAMP      NOT NULL,
  batch_id                  STRING         NOT NULL,
  source_system             STRING         NOT NULL
)
USING DELTA
PARTITIONED BY (region, transfer_date)
TBLPROPERTIES (
  'delta.enableChangeDataFeed'             = 'true',
  'compliance.sox_relevant'                = 'true',
  'compliance.immutability_after_approval' = 'true',
  'quality.layer'                          = 'bronze'
)
COMMENT 'Bronze — custody transfer / Bill of Lading events'
""")
print(f"✓  {BRONZE}.bronze_custody_transfer")

# COMMAND ----------

print("\n✅  All Bronze tables created successfully.")
spark.sql(f"SHOW TABLES IN {BRONZE}").show()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT current_catalog(), current_schema();
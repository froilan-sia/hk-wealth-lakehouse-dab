# Databricks notebook source
import dlt
from pyspark.sql import functions as F

CATALOG = spark.conf.get("bundle.catalog", "hk_wealth_prod")
VOLUME_BASE = f"/Volumes/{CATALOG}/landing/raw_feeds"

# ---------------- BRONZE LAYER (Auto Loader Incremental Ingestion) ----------------
@dlt.table(
    name=f"{CATALOG}.bronze.raw_clients",
    comment="Raw client master ingested incrementally via Auto Loader from Unity Catalog Volume"
)
def bronze_raw_clients():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{VOLUME_BASE}/clients")
        .withColumn("_ingested_at", F.current_timestamp())
    )

@dlt.table(
    name=f"{CATALOG}.bronze.raw_trades",
    comment="Raw HKEX/global trade events ingested via Auto Loader with schema evolution"
)
def bronze_raw_trades():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{VOLUME_BASE}/trades")
        .withColumn("_ingested_at", F.current_timestamp())
    )

# ---------------- SILVER LAYER (Quality Expectations + SCD Type 2) ----------------
dlt.create_streaming_table(
    name=f"{CATALOG}.silver.dim_clients_scd2",
    comment="Governed Client Dimension with SCD Type 2 history for risk-profile auditability"
)

dlt.apply_changes(
    target=f"{CATALOG}.silver.dim_clients_scd2",
    source=f"{CATALOG}.bronze.raw_clients",
    keys=["client_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=2
)

@dlt.table(
    name=f"{CATALOG}.silver.fact_trades_cleansed",
    comment="Validated trades enforcing positive quantity and valid client IDs"
)
@dlt.expect_or_drop("valid_positive_quantity", "quantity > 0")
@dlt.expect_or_drop("valid_client_id", "client_id IS NOT NULL")
def silver_fact_trades():
    return (
        dlt.read_stream(f"{CATALOG}.bronze.raw_trades")
        .withColumn("trade_ts", F.to_timestamp("trade_timestamp"))
        .withColumn("trade_date", F.to_date("trade_ts"))
        .withColumn("notional_hkd", F.round(F.col("quantity") * F.col("price_hkd"), 2))
    )

# ---------------- GOLD LAYER (Liquid Clustering for BI & App Serving) ----------------
@dlt.table(
    name=f"{CATALOG}.gold.kpi_wealth_summary",
    comment="Gold aggregated AUM & trading volume by district, risk tier, and ticker",
    cluster_by=["trade_date", "ticker"]
)
def gold_kpi_wealth_summary():
    trades = dlt.read(f"{CATALOG}.silver.fact_trades_cleansed")
    clients = dlt.read(f"{CATALOG}.silver.dim_clients_scd2").filter(F.col("__END_AT").isNull())
    return (
        trades.join(clients, "client_id", "inner")
        .groupBy("trade_date", "district", "risk_profile", "ticker", "security_name")
        .agg(
            F.count("trade_id").alias("trade_count"),
            F.sum("notional_hkd").alias("gross_volume_hkd"),
            F.avg("price_hkd").alias("avg_execution_price_hkd")
        )
    )


import os
import streamlit as st
import pandas as pd
from databricks import sql
from databricks.sdk.core import Config

st.set_page_config(page_title="HK Institutional Wealth & Governance Portal", layout="wide")
st.title("HK Institutional Wealth Lakehouse — Advisor & Compliance Portal")
st.caption("Powered by Databricks Serverless SQL, Unity Catalog & Liquid Clustering")

cfg = Config()

@st.cache_data(ttl=300)
def run_query(query: str) -> pd.DataFrame:
    with sql.connect(
        server_hostname=cfg.host,
        http_path=f"/sql/1.0/warehouses/{os.getenv('DATABRICKS_WAREHOUSE_ID', '539cb58d5795800e')}",
        credentials_provider=lambda: cfg.authenticate
    ) as conn:
        with conn.cursor() as cursor:
            cursor.execute(query)
            return cursor.fetchall_arrow().to_pandas()

col1, col2 = st.columns([2, 1])

with col1:
    st.subheader("Gold Layer: Daily Trading Volume by HKEX Ticker (HKD)")
    df_gold = run_query("""
        SELECT ticker, security_name, district, risk_profile,
               SUM(trade_count) AS trades, SUM(gross_volume_hkd) AS volume_hkd
        FROM hk_wealth_prod.gold.kpi_wealth_summary
        GROUP BY ALL ORDER BY volume_hkd DESC
    """)
    st.bar_chart(df_gold, x="ticker", y="volume_hkd", color="district")
    st.dataframe(df_gold, use_container_width=True)

with col2:
    st.subheader("Unity Catalog Dynamic PII Masking Verification")
    st.info("Live query against `silver.dim_clients_scd2` demonstrating automated HKID masking.")
    df_pii = run_query("""
        SELECT client_id, full_name, hkid_number, district, risk_profile
        FROM hk_wealth_prod.silver.dim_clients_scd2
        WHERE __END_AT IS NULL LIMIT 10
    """)
    st.dataframe(df_pii, use_container_width=True)


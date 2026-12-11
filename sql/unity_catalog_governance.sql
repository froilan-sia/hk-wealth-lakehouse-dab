-- 1. Create Masking UDF for Hong Kong ID (HKID) PII Compliance
CREATE OR REPLACE FUNCTION hk_wealth_prod.silver.mask_hkid(hkid STRING)
RETURNS STRING
RETURN CASE
  WHEN is_account_group_member('compliance_officers') THEN hkid
  ELSE CONCAT(LEFT(hkid, 3), '****(', RIGHT(hkid, 2))
END;

-- 2. Apply Column Mask to Silver Client Dimension
ALTER TABLE hk_wealth_prod.silver.dim_clients_scd2
ALTER COLUMN hkid_number SET MASK hk_wealth_prod.silver.mask_hkid;

-- 3. Add Enterprise Governance Tags & Comments
ALTER MATERIALIZED VIEW hk_wealth_prod.gold.kpi_wealth_summary
SET TAGS ('compliance_framework' = 'HKMA-SPM-TM-G-1', 'data_tier' = 'Gold', 'sensitivity' = 'internal');

COMMENT ON TABLE hk_wealth_prod.gold.kpi_wealth_summary
IS 'HKMA-governed Gold AUM & trading volume summary clustered by trade_date and ticker.';


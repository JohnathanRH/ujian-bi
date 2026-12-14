-- ===========================================================================
--  Read-only BI account for the dashboard (Metabase) and any analyst tools.
--  The ETL keeps using the `dw_admin` account for writes.
-- ===========================================================================
CREATE USER IF NOT EXISTS 'dw_bi'@'%' IDENTIFIED BY 'dw_bi_pw';
GRANT SELECT ON `olap_dw`.* TO 'dw_bi'@'%';
FLUSH PRIVILEGES;

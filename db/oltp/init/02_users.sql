-- ===========================================================================
--  Read-only extraction account used by the Airflow "extract_to_rustfs" DAG.
--  Grants SELECT only - the OLTP application user keeps full DML rights.
-- ===========================================================================
CREATE USER IF NOT EXISTS 'dw_reader'@'%' IDENTIFIED BY 'dw_reader_pw';
GRANT SELECT ON `oltrafficking`.* TO 'dw_reader'@'%';
FLUSH PRIVILEGES;

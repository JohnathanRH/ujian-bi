-- ===========================================================================
--  OLAP schema migrations for deployments created before the wide-text
--  columns were introduced.
--
--  The star schema is created from db/olap/init/*.sql, but those scripts only
--  run when MySQL initialises an empty data directory.  An existing
--  deployment therefore keeps the original narrow columns, and the ETL aborts
--  with "Data too long for column 'record_id'" as soon as a source row
--  carries one of the long UNODC aggregate labels.
--
--  This script is idempotent and can be applied to a live database:
--
--      docker compose exec -T olap-mysql \
--        mysql -udw_admin -pdw_admin_pw olap_dw < db/olap/migrations/01_widen_text_columns.sql
-- ===========================================================================
USE `olap_dw`;

-- dim_substance: the longest UNODC aggregate drug name is 176 characters
-- ("Total sedatives and tranquillizers (including the above, ...)").
ALTER TABLE `dim_substance`
  MODIFY COLUMN `drug_name` VARCHAR(255) NOT NULL;

-- fact_macro_seizures: footnotes are full chemical lists and source_ref
-- embeds the drug name.
ALTER TABLE `fact_macro_seizures`
  MODIFY COLUMN `source_ref`  VARCHAR(255) NOT NULL,
  MODIFY COLUMN `footnote`    VARCHAR(512) NULL;

-- fact_price_purity: source_ref embeds the drug name as well.
ALTER TABLE `fact_price_purity`
  MODIFY COLUMN `source_ref`  VARCHAR(255) NOT NULL;

-- fact_population_prevalence: "source" holds the full methodological note.
ALTER TABLE `fact_population_prevalence`
  MODIFY COLUMN `source`      VARCHAR(255) NULL,
  MODIFY COLUMN `source_ref`  VARCHAR(255) NOT NULL;

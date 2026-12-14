-- ===========================================================================
--  OLAP star schema - fact tables
--
--  Every fact table carries a deterministic `record_id` that is unique across
--  the whole table.  It is the natural key used by the Airflow ETL to load
--  data idempotently (INSERT ... ON DUPLICATE KEY UPDATE), so re-running a
--  DAG never duplicates rows.
-- ===========================================================================
USE `olap_dw`;

-- ---------------------------------------------------------------------------
-- fact_macro_seizures
--   UNODC macro seizures (World Drug Report) + agency operational seizures
--   harmonised into kilograms and incident counts.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `fact_macro_seizures` (
  `fact_id`        BIGINT       NOT NULL AUTO_INCREMENT,
  `record_id`      VARCHAR(191) NOT NULL COMMENT 'deterministic natural key',
  `geo_key`        INT          NOT NULL,
  `substance_key`  INT          NOT NULL,
  `date_key`       INT          NOT NULL,
  `seizure_kg`     DECIMAL(18,4) NOT NULL DEFAULT 0,
  `incident_count` INT          NOT NULL DEFAULT 1,
  `street_value_usd` DECIMAL(18,2) NULL COMMENT 'operational seizures only',
  `source_system`  VARCHAR(30)  NOT NULL COMMENT 'UNODC | AGENCY',
  `source_ref`     VARCHAR(150) NOT NULL COMMENT 'row / incident identifier',
  `source_detail`  VARCHAR(80)  NULL COMMENT 'UNODC source code (ARQ, Govt, ...)',
  `footnote`       VARCHAR(255) NULL,
  `loaded_at`      TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`fact_id`),
  UNIQUE KEY `uq_fact_macro_record` (`record_id`),
  KEY `idx_fact_macro_geo` (`geo_key`),
  KEY `idx_fact_macro_sub` (`substance_key`),
  KEY `idx_fact_macro_date` (`date_key`),
  KEY `idx_fact_macro_source` (`source_system`),
  CONSTRAINT `fk_fact_macro_geo` FOREIGN KEY (`geo_key`) REFERENCES `dim_geography` (`geo_key`),
  CONSTRAINT `fk_fact_macro_sub` FOREIGN KEY (`substance_key`) REFERENCES `dim_substance` (`substance_key`),
  CONSTRAINT `fk_fact_macro_date` FOREIGN KEY (`date_key`) REFERENCES `dim_date` (`date_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ---------------------------------------------------------------------------
-- fact_price_purity
--   UNODC price / purity observations + OSINT marketplace listings +
--   forensic laboratory results, all in one market-level fact.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `fact_price_purity` (
  `fact_id`             BIGINT       NOT NULL AUTO_INCREMENT,
  `record_id`           VARCHAR(191) NOT NULL,
  `geo_key`             INT          NOT NULL,
  `substance_key`       INT          NOT NULL,
  `market_level_key`    INT          NOT NULL,
  `date_key`            INT          NOT NULL,
  `typical_price_usd`   DECIMAL(16,4) NULL,
  `min_price_usd`       DECIMAL(16,4) NULL,
  `max_price_usd`       DECIMAL(16,4) NULL,
  `typical_purity_pct`  DECIMAL(8,3)  NULL,
  `min_purity_pct`      DECIMAL(8,3)  NULL,
  `max_purity_pct`      DECIMAL(8,3)  NULL,
  `price_per_gram_usd`  DECIMAL(18,6) NULL,
  `unit_type`           VARCHAR(40)  NULL,
  `measurement`         VARCHAR(40)  NULL,
  `platform_type`       VARCHAR(60)  NULL,
  `adulterants`         VARCHAR(255) NULL,
  `adulterant_detected` TINYINT(1)   NOT NULL DEFAULT 0,
  `is_novel_psychoactive` TINYINT(1) NOT NULL DEFAULT 0,
  `source_system`       VARCHAR(30)  NOT NULL COMMENT 'UNODC | OSINT | FORENSIC',
  `source_ref`          VARCHAR(150) NOT NULL,
  `loaded_at`           TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`fact_id`),
  UNIQUE KEY `uq_fact_price_record` (`record_id`),
  KEY `idx_fact_price_geo` (`geo_key`),
  KEY `idx_fact_price_sub` (`substance_key`),
  KEY `idx_fact_price_level` (`market_level_key`),
  KEY `idx_fact_price_date` (`date_key`),
  KEY `idx_fact_price_source` (`source_system`),
  CONSTRAINT `fk_fact_price_geo` FOREIGN KEY (`geo_key`) REFERENCES `dim_geography` (`geo_key`),
  CONSTRAINT `fk_fact_price_sub` FOREIGN KEY (`substance_key`) REFERENCES `dim_substance` (`substance_key`),
  CONSTRAINT `fk_fact_price_level` FOREIGN KEY (`market_level_key`) REFERENCES `dim_market_level` (`market_level_key`),
  CONSTRAINT `fk_fact_price_date` FOREIGN KEY (`date_key`) REFERENCES `dim_date` (`date_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ---------------------------------------------------------------------------
-- fact_population_prevalence
--   UNODC prevalence percentages joined with the World Bank population aged
--   15-64 to derive estimated user headcounts.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `fact_population_prevalence` (
  `fact_id`             BIGINT       NOT NULL AUTO_INCREMENT,
  `record_id`           VARCHAR(191) NOT NULL,
  `geo_key`             INT          NOT NULL,
  `substance_key`       INT          NOT NULL,
  `date_key`            INT          NOT NULL,
  `prevalence_pct`      DECIMAL(9,4)  NOT NULL,
  `prevalence_low_pct`  DECIMAL(9,4)  NULL,
  `prevalence_high_pct` DECIMAL(9,4)  NULL,
  `male_pct`            DECIMAL(9,4)  NULL,
  `female_pct`          DECIMAL(9,4)  NULL,
  `prevalence_period`   VARCHAR(20)  NOT NULL DEFAULT 'Annual',
  `population_15_64`    BIGINT        NULL COMMENT 'World Bank SP.POP.1564.TO',
  `estimated_users`     DECIMAL(18,2) NULL,
  `age_range`           VARCHAR(30)  NULL,
  `source`              VARCHAR(150) NULL,
  `method`              VARCHAR(80)  NULL,
  `source_system`       VARCHAR(30)  NOT NULL DEFAULT 'UNODC',
  `source_ref`          VARCHAR(150) NOT NULL,
  `loaded_at`           TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`fact_id`),
  UNIQUE KEY `uq_fact_prevalence_record` (`record_id`),
  KEY `idx_fact_prev_geo` (`geo_key`),
  KEY `idx_fact_prev_sub` (`substance_key`),
  KEY `idx_fact_prev_date` (`date_key`),
  KEY `idx_fact_prev_period` (`prevalence_period`),
  CONSTRAINT `fk_fact_prev_geo` FOREIGN KEY (`geo_key`) REFERENCES `dim_geography` (`geo_key`),
  CONSTRAINT `fk_fact_prev_sub` FOREIGN KEY (`substance_key`) REFERENCES `dim_substance` (`substance_key`),
  CONSTRAINT `fk_fact_prev_date` FOREIGN KEY (`date_key`) REFERENCES `dim_date` (`date_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

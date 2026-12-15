-- ===========================================================================
--  OLAP star schema - dimensions
--  Grain notes
--    dim_date        : one row per calendar year (the analytical grain)
--    dim_geography   : one row per country (ISO3 keyed)
--    dim_substance   : one row per drug group / subgroup / substance triple
--    dim_market_level: one row per level of sale x unit x source system
-- ===========================================================================
USE `olap_dw`;

-- ---------------------------------------------------------------------------
-- dim_date
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `dim_date` (
  `date_key`      INT          NOT NULL COMMENT 'Calendar year, e.g. 2024',
  `year`          SMALLINT     NOT NULL,
  `decade`        VARCHAR(20)  NOT NULL COMMENT 'e.g. 2020-2029',
  `period_label`  VARCHAR(40)  NOT NULL COMMENT 'e.g. 2020-2024 (5-year band)',
  `is_recent`     TINYINT(1)   NOT NULL DEFAULT 0,
  PRIMARY KEY (`date_key`),
  KEY `idx_dim_date_year` (`year`),
  KEY `idx_dim_date_decade` (`decade`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ---------------------------------------------------------------------------
-- dim_geography
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `dim_geography` (
  `geo_key`          INT          NOT NULL AUTO_INCREMENT,
  `iso3_code`        VARCHAR(3)   NOT NULL,
  `country_name`     VARCHAR(150) NOT NULL,
  `region`           VARCHAR(60)  NOT NULL DEFAULT 'Unknown',
  `sub_region`       VARCHAR(90)  NOT NULL DEFAULT 'Unclassified',
  `world_bank_region` VARCHAR(90) NULL,
  `iso2_code`        VARCHAR(2)   NULL,
  `is_aggregate`     TINYINT(1)   NOT NULL DEFAULT 0,
  `created_at`       TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`geo_key`),
  UNIQUE KEY `uq_dim_geo_iso3` (`iso3_code`),
  KEY `idx_dim_geo_region` (`region`),
  KEY `idx_dim_geo_subregion` (`sub_region`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ---------------------------------------------------------------------------
-- dim_substance
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `dim_substance` (
  `substance_key`        INT          NOT NULL AUTO_INCREMENT,
  `drug_group`           VARCHAR(90)  NOT NULL,
  `drug_subgroup`        VARCHAR(90)  NOT NULL DEFAULT 'Unclassified',
  `drug_name`            VARCHAR(255) NOT NULL,
  `is_synthetic_or_nps`  TINYINT(1)   NOT NULL DEFAULT 0,
  `is_controlled`        TINYINT(1)   NOT NULL DEFAULT 1,
  `created_at`           TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`substance_key`),
  UNIQUE KEY `uq_dim_substance` (`drug_group`,`drug_subgroup`,`drug_name`),
  KEY `idx_dim_substance_group` (`drug_group`),
  KEY `idx_dim_substance_synthetic` (`is_synthetic_or_nps`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ---------------------------------------------------------------------------
-- dim_market_level
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `dim_market_level` (
  `market_level_key`  INT          NOT NULL AUTO_INCREMENT,
  `level_of_sale`     VARCHAR(40)  NOT NULL,
  `unit_type`         VARCHAR(40)  NOT NULL,
  `source_system`     VARCHAR(30)  NOT NULL,
  `created_at`        TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`market_level_key`),
  UNIQUE KEY `uq_dim_market_level` (`level_of_sale`,`unit_type`,`source_system`),
  KEY `idx_dim_market_source` (`source_system`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

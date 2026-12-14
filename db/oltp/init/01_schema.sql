-- ===========================================================================
--  Source OLTP schema - operational narcotics intelligence database
--  This database is deliberately unaware of the data warehouse; it only
--  contains the operational application data plus a read-only extraction
--  account (dw_reader) created in 02_users.sql.
-- ===========================================================================
CREATE DATABASE IF NOT EXISTS `oltrafficking`
  DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE `oltrafficking`;

-- ---------------------------------------------------------------------------
-- Operational seizure incidents (2015-2024)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `operational_seizures` (
  `incident_id`            VARCHAR(24)  NOT NULL,
  `incident_date`          DATE         NOT NULL,
  `iso3_code`              VARCHAR(3)   NOT NULL,
  `port_or_city`           VARCHAR(120) NOT NULL,
  `trafficking_mode`       VARCHAR(40)  NOT NULL,
  `drug_name`              VARCHAR(120) NOT NULL,
  `drug_group`             VARCHAR(80)  NOT NULL,
  `quantity_kg`            DECIMAL(14,4) NOT NULL DEFAULT 0,
  `estimated_street_value_usd` DECIMAL(16,2) NOT NULL DEFAULT 0,
  `ingested_at`            TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`incident_id`),
  KEY `idx_seiz_date`   (`incident_date`),
  KEY `idx_seiz_iso3`   (`iso3_code`),
  KEY `idx_seiz_drug`   (`drug_group`,`drug_name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ---------------------------------------------------------------------------
-- Forensic laboratory results attached to seizure incidents
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `forensic_lab_samples` (
  `sample_id`              VARCHAR(24)  NOT NULL,
  `seizure_incident_id`    VARCHAR(24)  NOT NULL,
  `test_date`              DATE         NOT NULL,
  `detected_substance`     VARCHAR(120) NOT NULL,
  `purity_pct`             DECIMAL(6,2) NULL,
  `adulterants`            VARCHAR(255) NULL,
  `is_novel_psychoactive`  TINYINT(1)   NOT NULL DEFAULT 0,
  `ingested_at`            TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`sample_id`),
  KEY `idx_sample_incident` (`seizure_incident_id`),
  KEY `idx_sample_date`     (`test_date`),
  KEY `idx_sample_nps`      (`is_novel_psychoactive`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ---------------------------------------------------------------------------
-- OSINT / darknet marketplace listings
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `osint_market_listings` (
  `listing_id`             VARCHAR(24)  NOT NULL,
  `scraped_date`           DATE         NOT NULL,
  `vendor_region_iso3`     VARCHAR(3)   NOT NULL,
  `drug_name`              VARCHAR(120) NOT NULL,
  `unit_price_usd`         DECIMAL(12,4) NOT NULL,
  `unit_type`              VARCHAR(40)  NOT NULL,
  `advertised_purity_pct`   DECIMAL(6,2) NULL,
  `platform_type`          VARCHAR(40)  NOT NULL,
  `ingested_at`            TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`listing_id`),
  KEY `idx_listing_date`  (`scraped_date`),
  KEY `idx_listing_vendor`(`vendor_region_iso3`),
  KEY `idx_listing_drug`  (`drug_name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

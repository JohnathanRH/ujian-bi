-- ===========================================================================
--  OLAP star schema - analytical views for the BI dashboard
-- ===========================================================================
USE `olap_dw`;

-- ---------------------------------------------------------------------------
-- vw_trafficking_volume_trends
--   Seizure volumes by region, drug group and year, comparing the UNODC
--   macro totals with the agency's own operational seizures.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW `vw_trafficking_volume_trends` AS
SELECT
    g.`region`                                   AS `region`,
    g.`sub_region`                               AS `sub_region`,
    s.`drug_group`                               AS `drug_group`,
    d.`year`                                     AS `year`,
    SUM(CASE WHEN f.`source_system` = 'UNODC'  THEN f.`seizure_kg` ELSE 0 END) AS `unodc_seizure_kg`,
    SUM(CASE WHEN f.`source_system` = 'AGENCY' THEN f.`seizure_kg` ELSE 0 END) AS `agency_seizure_kg`,
    SUM(f.`seizure_kg`)                          AS `total_seizure_kg`,
    SUM(CASE WHEN f.`source_system` = 'UNODC'  THEN f.`incident_count` ELSE 0 END) AS `unodc_report_lines`,
    SUM(CASE WHEN f.`source_system` = 'AGENCY' THEN f.`incident_count` ELSE 0 END) AS `agency_incidents`,
    SUM(f.`street_value_usd`)                    AS `agency_street_value_usd`,
    ROUND(
        CASE WHEN SUM(CASE WHEN f.`source_system` = 'UNODC' THEN f.`seizure_kg` ELSE 0 END) > 0
             THEN SUM(CASE WHEN f.`source_system` = 'AGENCY' THEN f.`seizure_kg` ELSE 0 END)
                  / SUM(CASE WHEN f.`source_system` = 'UNODC' THEN f.`seizure_kg` ELSE 0 END) * 100
             ELSE NULL END, 4)                   AS `agency_to_unodc_coverage_pct`
FROM `fact_macro_seizures` f
JOIN `dim_geography` g ON g.`geo_key` = f.`geo_key`
JOIN `dim_substance` s ON s.`substance_key` = f.`substance_key`
JOIN `dim_date` d ON d.`date_key` = f.`date_key`
GROUP BY g.`region`, g.`sub_region`, s.`drug_group`, d.`year`;

-- ---------------------------------------------------------------------------
-- vw_price_purity_arbitrage
--   Wholesale vs. retail price per gram and purity spreads per country and
--   substance.  A wide retail premium signals a profitable trafficking leg.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW `vw_price_purity_arbitrage` AS
SELECT
    x.`iso3_code`,
    x.`country_name`,
    x.`region`,
    x.`sub_region`,
    x.`drug_group`,
    x.`drug_name`,
    x.`wholesale_usd_per_gram`,
    x.`retail_usd_per_gram`,
    ROUND(x.`retail_usd_per_gram` - x.`wholesale_usd_per_gram`, 4) AS `spread_usd_per_gram`,
    ROUND(
        CASE WHEN x.`wholesale_usd_per_gram` > 0
             THEN (x.`retail_usd_per_gram` - x.`wholesale_usd_per_gram`)
                  / x.`wholesale_usd_per_gram` * 100
             ELSE NULL END, 2) AS `retail_premium_pct`,
    x.`wholesale_purity_pct`,
    x.`retail_purity_pct`,
    ROUND(x.`retail_purity_pct` - x.`wholesale_purity_pct`, 3) AS `purity_spread_pct`,
    x.`wholesale_observations`,
    x.`retail_observations`
FROM (
    SELECT
        g.`iso3_code`,
        g.`country_name`,
        g.`region`,
        g.`sub_region`,
        s.`drug_group`,
        s.`drug_name`,
        MAX(CASE WHEN m.`level_of_sale` = 'Wholesale' THEN f.`price_per_gram_usd` END) AS `wholesale_usd_per_gram`,
        MAX(CASE WHEN m.`level_of_sale` = 'Retail'    THEN f.`price_per_gram_usd` END) AS `retail_usd_per_gram`,
        MAX(CASE WHEN m.`level_of_sale` = 'Wholesale' THEN f.`typical_purity_pct` END) AS `wholesale_purity_pct`,
        MAX(CASE WHEN m.`level_of_sale` = 'Retail'    THEN f.`typical_purity_pct` END) AS `retail_purity_pct`,
        COUNT(DISTINCT CASE WHEN m.`level_of_sale` = 'Wholesale' THEN f.`record_id` END) AS `wholesale_observations`,
        COUNT(DISTINCT CASE WHEN m.`level_of_sale` = 'Retail'    THEN f.`record_id` END) AS `retail_observations`
    FROM `fact_price_purity` f
    JOIN `dim_geography` g ON g.`geo_key` = f.`geo_key`
    JOIN `dim_substance` s ON s.`substance_key` = f.`substance_key`
    JOIN `dim_market_level` m ON m.`market_level_key` = f.`market_level_key`
    WHERE f.`price_per_gram_usd` IS NOT NULL OR f.`typical_purity_pct` IS NOT NULL
    GROUP BY g.`iso3_code`, g.`country_name`, g.`region`, g.`sub_region`,
             s.`drug_group`, s.`drug_name`
) x;

-- ---------------------------------------------------------------------------
-- vw_estimated_users_by_country
--   Estimated drug using population (ages 15-64) from UNODC prevalence
--   combined with the World Bank population denominator.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW `vw_estimated_users_by_country` AS
SELECT
    g.`iso3_code`                                    AS `iso3_code`,
    g.`country_name`                                 AS `country_name`,
    g.`region`                                       AS `region`,
    g.`sub_region`                                   AS `sub_region`,
    s.`drug_group`                                   AS `drug_group`,
    s.`drug_name`                                    AS `drug_name`,
    d.`year`                                         AS `year`,
    MAX(f.`prevalence_pct`)                          AS `prevalence_pct`,
    MAX(f.`prevalence_low_pct`)                      AS `prevalence_low_pct`,
    MAX(f.`prevalence_high_pct`)                     AS `prevalence_high_pct`,
    MAX(f.`population_15_64`)                        AS `population_15_64`,
    ROUND(MAX(f.`estimated_users`))                  AS `estimated_users`,
    ROUND(
        MAX(f.`prevalence_low_pct`) / 100 * MAX(f.`population_15_64`)
    )                                                AS `estimated_users_low`,
    ROUND(
        MAX(f.`prevalence_high_pct`) / 100 * MAX(f.`population_15_64`)
    )                                                AS `estimated_users_high`
FROM `fact_population_prevalence` f
JOIN `dim_geography` g ON g.`geo_key` = f.`geo_key`
JOIN `dim_substance` s ON s.`substance_key` = f.`substance_key`
JOIN `dim_date` d ON d.`date_key` = f.`date_key`
WHERE f.`prevalence_period` = 'Annual'
  AND f.`population_15_64` IS NOT NULL
GROUP BY g.`iso3_code`, g.`country_name`, g.`region`, g.`sub_region`,
         s.`drug_group`, s.`drug_name`, d.`year`;

-- ---------------------------------------------------------------------------
-- vw_emerging_synthetic_threats
--   NPS prevalence, synthetic seizure growth and forensic adulterant
--   detection rates - the early-warning view for emerging threats.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW `vw_emerging_synthetic_threats` AS
SELECT
    g.`iso3_code`                                AS `iso3_code`,
    g.`country_name`                             AS `country_name`,
    g.`region`                                   AS `region`,
    d.`year`                                     AS `year`,
    ROUND(SUM(CASE WHEN s.`is_synthetic_or_nps` = 1 THEN f.`seizure_kg` ELSE 0 END), 4) AS `synthetic_seizure_kg`,
    SUM(CASE WHEN s.`is_synthetic_or_nps` = 1 THEN f.`incident_count` ELSE 0 END)      AS `synthetic_incidents`,
    ROUND(SUM(CASE WHEN s.`is_synthetic_or_nps` = 0 THEN f.`seizure_kg` ELSE 0 END), 4) AS `non_synthetic_seizure_kg`,
    ROUND(
        CASE WHEN SUM(CASE WHEN s.`is_synthetic_or_nps` = 0 THEN f.`seizure_kg` ELSE 0 END) > 0
             THEN SUM(CASE WHEN s.`is_synthetic_or_nps` = 1 THEN f.`seizure_kg` ELSE 0 END)
                  / SUM(CASE WHEN s.`is_synthetic_or_nps` = 0 THEN f.`seizure_kg` ELSE 0 END) * 100
             ELSE NULL END, 4)                  AS `synthetic_share_pct`,
    prev.`nps_prevalence_pct`                    AS `nps_prevalence_pct`,
    prev.`nps_substance`                         AS `nps_substance`,
    lab.`samples_analysed`                       AS `forensic_samples_analysed`,
    lab.`nps_samples`                            AS `forensic_nps_samples`,
    lab.`adulterant_detected_samples`            AS `forensic_adulterant_detected`,
    ROUND(
        CASE WHEN lab.`samples_analysed` > 0
             THEN lab.`adulterant_detected_samples` / lab.`samples_analysed` * 100
             ELSE NULL END, 2)                  AS `adulterant_detection_rate_pct`,
    ROUND(lab.`avg_purity_pct`, 2)               AS `forensic_avg_purity_pct`
FROM `fact_macro_seizures` f
JOIN `dim_geography` g ON g.`geo_key` = f.`geo_key`
JOIN `dim_substance` s ON s.`substance_key` = f.`substance_key`
JOIN `dim_date` d ON d.`date_key` = f.`date_key`
LEFT JOIN (
    SELECT
        fp.`geo_key`            AS `geo_key`,
        fp.`date_key`           AS `date_key`,
        MAX(fp.`prevalence_pct`) AS `nps_prevalence_pct`,
        MAX(ps.`drug_name`)     AS `nps_substance`
    FROM `fact_population_prevalence` fp
    JOIN `dim_substance` ps ON ps.`substance_key` = fp.`substance_key`
    WHERE ps.`is_synthetic_or_nps` = 1
    GROUP BY fp.`geo_key`, fp.`date_key`
) prev ON prev.`geo_key` = f.`geo_key` AND prev.`date_key` = f.`date_key`
LEFT JOIN (
    SELECT
        fpp.`geo_key`                                    AS `geo_key`,
        fpp.`date_key`                                   AS `date_key`,
        COUNT(*)                                         AS `samples_analysed`,
        SUM(fpp.`is_novel_psychoactive`)                 AS `nps_samples`,
        SUM(fpp.`adulterant_detected`)                   AS `adulterant_detected_samples`,
        AVG(fpp.`typical_purity_pct`)                    AS `avg_purity_pct`
    FROM `fact_price_purity` fpp
    WHERE fpp.`source_system` = 'FORENSIC'
    GROUP BY fpp.`geo_key`, fpp.`date_key`
) lab ON lab.`geo_key` = f.`geo_key` AND lab.`date_key` = f.`date_key`
GROUP BY g.`iso3_code`, g.`country_name`, g.`region`, d.`year`,
         prev.`nps_prevalence_pct`, prev.`nps_substance`,
         lab.`samples_analysed`, lab.`nps_samples`,
         lab.`adulterant_detected_samples`, lab.`avg_purity_pct`;

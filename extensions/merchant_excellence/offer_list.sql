-- Copyright 2024 Google LLC
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

CREATE OR REPLACE TABLE ${PROJECT_NAME}.${DATASET_NAME}.MEX_Offer_List
  PARTITION BY
    extraction_date
  OPTIONS (
    partition_expiration_days = 60)
AS
WITH
  AllAccounts AS (
    -- Flat Merchant API v1 accounts: one row per (leaf) account; parent
    -- self-joined for the aggregator name. Advanced/MCA accounts are excluded.
    SELECT
      A.account_id AS merchant_id,
      A.account_name AS merchant_name,
      IFNULL(A.parent_account, 0) AS aggregator_id,
      P.account_name AS aggregator_name,
    FROM ${PROJECT_NAME}.${DATASET_NAME}.accounts AS A
    LEFT JOIN ${PROJECT_NAME}.${DATASET_NAME}.accounts AS P
      ON A.parent_account = P.account_id
    WHERE NOT A.is_advanced
  ),
  AccountNames AS (
    SELECT DISTINCT
      A.merchant_id,
      A.merchant_name,
      A.aggregator_id,
      A.aggregator_name,
      CONCAT(A.merchant_name, ' (', A.merchant_id, ')') AS merchant_name_with_id
    FROM AllAccounts AS A
  ),
  Account AS (
    SELECT DISTINCT
      A.merchant_id,
      A.aggregator_id,
    FROM
      AllAccounts AS A
  ),
  AdsStats AS (
    SELECT
      P.segments.productMerchantId AS merchant_id,
      CONCAT(
        LOWER(P.segments.productChannel),
        ":",
        L.languageConstant.code,
        ":",
        P.segments.productFeedLabel,
        ":",
        P.segments.productItemId) AS product_id,
      SUM(P.metrics.impressions) AS impressions_last30days,
      SUM(P.metrics.clicks) AS clicks_last30days
    FROM ${PROJECT_NAME}.${DATASET_NAME}.performance AS P
    LEFT JOIN ${PROJECT_NAME}.${DATASET_NAME}.language AS L
      ON P.segments.productLanguage = L.languageConstant.resourceName
    GROUP BY
      merchant_id,
      product_id
  ),
  EnabledDestinations AS (
    SELECT DISTINCT
      account_id AS merchant_id,
      COALESCE(
        NULLIF(P.product.name, ''),
        CONCAT(P.account_id, ':', COALESCE(P.channel, 'online'), ':', P.offer_id)
      ) AS product_key,
      offer_id AS product_id,
      EXISTS(
        SELECT 1
        FROM P.status.destination_statuses
        WHERE reporting_context = 'FREE_LISTINGS'
      ) AS has_free_listings_enabled,
    FROM
      ${PROJECT_NAME}.${DATASET_NAME}.products AS P,
      P.status.destination_statuses AS DS
  ),
  ProductStatus AS (
    SELECT
      account_id AS merchant_id,
      IF(DS.reporting_context = 'LOCAL_INVENTORY_ADS', 'local', 'online') AS channel,
      COALESCE(
        NULLIF(P.product.name, ''),
        CONCAT(P.account_id, ':', COALESCE(P.channel, 'online'), ':', P.offer_id)
      ) AS product_key,
      offer_id AS product_id,
      P.status.item_level_issues,
      ARRAY(
        SELECT DISTINCT x
        FROM
          UNNEST(
            ARRAY_CONCAT(DS.approved_countries, DS.pending_countries, DS.disapproved_countries))
            AS x
      ) AS targeted_countries,
      DS AS destination_statuses,
      ED.has_free_listings_enabled,
    FROM ${PROJECT_NAME}.${DATASET_NAME}.products AS P
    LEFT JOIN P.status.destination_statuses AS DS
    LEFT JOIN EnabledDestinations AS ED
      ON ED.product_key = COALESCE(
        NULLIF(P.product.name, ''),
        CONCAT(P.account_id, ':', COALESCE(P.channel, 'online'), ':', P.offer_id)
      )
      AND ED.merchant_id = P.account_id
    WHERE DS.reporting_context IN ('SHOPPING_ADS', 'LOCAL_INVENTORY_ADS')
  ),
  ItemIssues AS (
    SELECT
      P.account_id AS merchant_id,
      IF(ILI.reporting_context = 'LOCAL_INVENTORY_ADS', 'local', 'online') AS channel,
      COALESCE(
        NULLIF(P.product.name, ''),
        CONCAT(P.account_id, ':', COALESCE(P.channel, 'online'), ':', P.offer_id)
      ) AS product_key,
      P.offer_id AS product_id,
      country,
      ARRAY_AGG(DISTINCT ILI.description) AS item_issues
    FROM
      ${PROJECT_NAME}.${DATASET_NAME}.products AS P,
      P.status.item_level_issues AS ILI,
      ILI.applicable_countries AS country
    WHERE ILI.reporting_context IN ('SHOPPING_ADS', 'LOCAL_INVENTORY_ADS')
    GROUP BY
      merchant_id,
      channel,
      product_key,
      product_id,
      country
  ),
  ProductStatusCountry AS (
    SELECT
      CAST(PS.merchant_id AS INT64) AS merchant_id,
      PS.channel,
      PS.product_key,
      PS.product_id,
      targeted_country,
      EXISTS(
        SELECT 1
        FROM PS.destination_statuses.disapproved_countries AS disapproved_country
        WHERE disapproved_country = targeted_country
      ) AS is_disapproved,
      II.item_issues,
      PS.has_free_listings_enabled,
    FROM ProductStatus AS PS, PS.targeted_countries AS targeted_country
    LEFT JOIN ItemIssues AS II
      ON
        II.product_key = PS.product_key
        AND II.channel = PS.channel
        AND II.country = targeted_country
        AND II.merchant_id = PS.merchant_id
  ),
  AllShippingData AS (
    -- Native Merchant API v1 flat per-account shipping settings. The
    -- old {settings, children[]} envelope is gone; each row is one account.
    SELECT
      account_id AS accountId,
      services
    FROM ${PROJECT_NAME}.${DATASET_NAME}.shippingsettings
  ),
  AccountLevelShipping AS (
    SELECT DISTINCT
      accountId AS merchant_id,
      ARRAY_LENGTH(services) > 0 AS has_account_level_shipping,
      EXISTS(
        SELECT *
        FROM SS.services
        WHERE
          delivery_time.max_transit_days IS NOT NULL
          AND delivery_time.min_transit_days IS NOT NULL
          AND delivery_time.min_handling_days IS NOT NULL
          AND delivery_time.max_handling_days IS NOT NULL
      ) AS has_account_level_shipping_speed,
      EXISTS(
        SELECT *
        FROM SS.services
        WHERE
          delivery_time.max_transit_days IS NOT NULL
          AND delivery_time.max_handling_days IS NOT NULL
          AND delivery_time.max_transit_days + delivery_time.max_handling_days <= 3
      ) AS has_account_level_fast_shipping,
      EXISTS(
        SELECT *
        FROM
          SS.services AS S,
          S.rate_groups AS RG,
          RG.main_table.rows AS RS,
          RS.cells AS C
        WHERE
          C.flat_rate.amount_micros = 0
      )
        OR EXISTS(
          SELECT *
          FROM
            SS.services AS S,
            S.rate_groups AS RG
          WHERE RG.single_value.flat_rate.amount_micros = 0
        ) AS has_account_level_free_shipping
    FROM AllShippingData AS SS
  ),
  Products AS (
    SELECT
      IFNULL(AC.aggregator_id, 0) AS aggregator_id,
      PSC.merchant_id,
      PSC.channel,
      PSC.product_id,
      PSC.targeted_country,
      PSC.is_disapproved,
      PSC.item_issues,
      PSC.has_free_listings_enabled,
      P.product.offer_id AS item_id,
      P.product.content_language AS language,
      IFNULL(P.product.product_attributes.brand, '') AS brand,
      IFNULL(P.product.product_attributes.custom_label_0, '') AS custom_label_0,
      IFNULL(P.product.product_attributes.custom_label_1, '') AS custom_label_1,
      IFNULL(P.product.product_attributes.custom_label_2, '') AS custom_label_2,
      IFNULL(P.product.product_attributes.custom_label_3, '') AS custom_label_3,
      IFNULL(P.product.product_attributes.custom_label_4, '') AS custom_label_4,
      IFNULL(SPLIT(P.product.product_attributes.product_types[SAFE_OFFSET(0)], ' > ')[SAFE_OFFSET(0)], '')
        AS product_type_lvl1,
      IFNULL(SPLIT(P.product.product_attributes.product_types[SAFE_OFFSET(0)], ' > ')[SAFE_OFFSET(1)], '')
        AS product_type_lvl2,
      IFNULL(SPLIT(P.product.product_attributes.product_types[SAFE_OFFSET(0)], ' > ')[SAFE_OFFSET(2)], '')
        AS product_type_lvl3,
      P.product.product_attributes.gtins[SAFE_ORDINAL(1)] AS gtin,
      P.product.product_attributes.description,
      P.product.product_attributes.title,
      P.product.product_attributes.color,
      P.product.product_attributes.age_group,
      P.product.product_attributes.gender,
      P.product.product_attributes.size,
      P.product.product_attributes.additional_image_links,
      P.product.product_attributes.sale_price,
      P.product.product_attributes.item_group_id,
      P.product.product_attributes.product_types,
      P.product.product_attributes.product_highlights,
      P.product.product_attributes.shipping,
      P.product.product_attributes.lifestyle_image_links,
      P.product.product_attributes.cost_of_goods_sold,
      P.product.product_attributes.condition,
      JSON_QUERY(TO_JSON(P.product.product_attributes), '$.installment') AS installment,
      JSON_VALUE(TO_JSON(P.product.product_attributes), '$.pickup_method') AS pickup_method,
      P.status.destination_statuses,
      (P.has_shopping_targeting OR P.has_performance_max_targeting) AS has_targeting,
      IFNULL(AD.impressions_last30days, 0) > 0 AS had_impressions,
      IFNULL(AD.clicks_last30days, 0) > 0 AS had_clicks,
      ALS.has_account_level_shipping,
      ALS.has_account_level_shipping_speed,
      ALS.has_account_level_fast_shipping,
      ALS.has_account_level_free_shipping,
    FROM ProductStatusCountry AS PSC
    INNER JOIN ${PROJECT_NAME}.${DATASET_NAME}.products AS P
      ON
        CAST(P.account_id AS INT64) = PSC.merchant_id
        AND COALESCE(
          NULLIF(P.product.name, ''),
          CONCAT(P.account_id, ':', COALESCE(P.channel, 'online'), ':', P.offer_id)
        ) = PSC.product_key
    LEFT JOIN AdsStats AS AD
      ON
        CAST(AD.merchant_id AS INT64) = CAST(PSC.merchant_id AS INT64)
        AND LOWER(AD.product_id) = LOWER(PSC.product_id)
    LEFT JOIN Account AS AC
      ON AC.merchant_id = PSC.merchant_id
    LEFT JOIN AccountLevelShipping AS ALS
      ON ALS.merchant_id = PSC.merchant_id
  ),
  DisapprovedOffers AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items disapproved' AS metric_name,
      'item disapproved' AS data_quality_flag,
    FROM Products
    WHERE is_disapproved
  ),
  OffersWithBrand AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items that have brand' AS metric_name,
      'no brand' AS data_quality_flag,
    FROM Products
    WHERE
      IFNULL(brand, '') = ''
  ),
  OffersWithGtin AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items that have gtin' AS metric_name,
      'no gtin' AS data_quality_flag,
    FROM Products
    WHERE
      gtin IS NULL
  ),
  OffersWithDescription500 AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with description length >= 500' AS metric_name,
      'description length < 500' AS data_quality_flag,
    FROM Products
    WHERE
      LENGTH(description) < 500
  ),
  OffersWithTitle30 AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with title length >= 30' AS metric_name,
      'title length < 30' AS data_quality_flag,
    FROM Products
    WHERE
      LENGTH(title) < 30
  ),
  OffersWithColor AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with color' AS metric_name,
      'no color' AS data_quality_flag,
    FROM Products
    WHERE
      color IS NULL
  ),
  OffersWithAgeGroup AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with age group' AS metric_name,
      'no age group' AS data_quality_flag,
    FROM Products
    WHERE
      age_group IS NULL
  ),
  OffersWithGender AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with gender' AS metric_name,
      'no gender' AS data_quality_flag,
    FROM Products
    WHERE
      gender IS NULL
  ),
  OffersWithSize AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with size' AS metric_name,
      'no size' AS data_quality_flag,
    FROM Products
    WHERE
      -- v1 exposes a single `size` string (was the repeated `sizes`).
      IFNULL(size, '') = ''
  ),
  OffersWith3AdditionalImages AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with 3 or more additional images' AS metric_name,
      'no additional images' AS data_quality_flag,
    FROM Products
    WHERE
      ARRAY_LENGTH(IFNULL(additional_image_links, [])) > 2
  ),
  OffersWithCustomLabel AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with custom label' AS metric_name,
      'no custom labels' AS data_quality_flag,
    FROM Products
    WHERE
      IFNULL(custom_label_0, '') = ''
      AND IFNULL(custom_label_1, '') = ''
      AND IFNULL(custom_label_2, '') = ''
      AND IFNULL(custom_label_3, '') = ''
      AND IFNULL(custom_label_4, '') = ''
  ),
  OffersWithSalePrice AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with sale price' AS metric_name,
      'no sale price' AS data_quality_flag,
    FROM Products
    WHERE
      IFNULL(sale_price.amount_micros, 0) = 0
  ),
  OffersWithItemGroupId AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with item_group_id' AS metric_name,
      'no item_group_id' AS data_quality_flag,
    FROM Products
    WHERE
      item_group_id IS NULL
  ),
  OffersWithRobotsIssue AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with robots.txt issue' AS metric_name,
      'robots.txt issue' AS data_quality_flag,
    FROM Products
    WHERE
      EXISTS(
        SELECT 1
        FROM UNNEST(item_issues) AS e
        WHERE e LIKE '%page not crawlable due to robots.txt%'
      )
  ),
  OffersWithGenericImages AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with generic image' AS metric_name,
      'generic image' AS data_quality_flag,
    FROM Products
    WHERE
      EXISTS(
        SELECT 1
        FROM UNNEST(item_issues) AS e
        WHERE e = 'Generic image'
      )
  ),
  OffersGoodProductTypeDepth AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with good product_type depth' AS metric_name,
      'product_type depth < 3' AS data_quality_flag,
    FROM Products
    WHERE
      NOT EXISTS(
        SELECT 1
        FROM UNNEST(product_types) AS e
        WHERE ARRAY_LENGTH(SPLIT(e, ' > ')) > 2
      )
  ),
  OffersWithInvalidGtins AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with invalid gtins' AS metric_name,
      'invalid gtin' AS data_quality_flag,
    FROM Products
    WHERE
      EXISTS(
        SELECT 1
        FROM UNNEST(item_issues) AS e
        WHERE
          e IN (
            'Unsupported value due to restrictions: GTIN [gtin]',
            'Invalid value [gtin]',
            'Incorrect identifier [gtin]',
            'Ambiguous value [gtin]',
            'Invalid product identifier [gtin]',
            'Unsupported value due to restricted prefix [gtin]')
      )
  ),
  OffersWithClicks AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with clicks' AS metric_name,
      'no clicks' AS data_quality_flag,
    FROM Products
    WHERE
      NOT had_clicks
  ),
  OffersWithImpressions AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with impressions' AS metric_name,
      'no impressions' AS data_quality_flag,
    FROM Products
    WHERE
      NOT had_impressions
  ),
  OffersTargeted AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% targeted items' AS metric_name,
      'not targeted' AS data_quality_flag,
    FROM Products
    WHERE
      NOT has_targeting
  ),
  OffersWithProductHighlights AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with product highlight attributes' AS metric_name,
      'no product highlight' AS data_quality_flag,
    FROM Products
    WHERE
      ARRAY_LENGTH(IFNULL(product_highlights, [])) = 0
  ),
  OffersWithPriceAvailabilityConditionAIU AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with price / availability / condition AIU' AS metric_name,
      'price/availability/condition AIU active' AS data_quality_flag,
    FROM Products
    WHERE
      EXISTS(
        SELECT 1
        FROM UNNEST(item_issues) AS e
        WHERE e LIKE '%Automatic item updates active%'
      )
  ),
  LiaOffersApproved AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      'LIA: % approved items' AS metric_name,
      'LIA item disapproved' AS data_quality_flag,
    FROM Products
    WHERE
      channel = 'local'
      AND is_disapproved
  ),
  OffersWithShipping AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with shipping' AS metric_name,
      'no shipping attribute' AS data_quality_flag,
    FROM Products
    WHERE
      ARRAY_LENGTH(IFNULL(shipping, [])) = 0
      AND NOT has_account_level_shipping
  ),
  OffersWithShippingSpeed AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with shipping speed' AS metric_name,
      'no shipping speed attribute' AS data_quality_flag,
    FROM Products AS P
    WHERE
      (
        ARRAY_LENGTH(IFNULL(shipping, [])) > 0
        AND NOT EXISTS(
          SELECT *
          FROM P.shipping
          WHERE
            min_handling_time IS NOT NULL
            AND max_handling_time IS NOT NULL
            AND min_transit_time IS NOT NULL
            AND max_transit_time IS NOT NULL
        ))
      OR (
        ARRAY_LENGTH(IFNULL(shipping, [])) = 0
        AND NOT has_account_level_shipping_speed)
  ),
  OffersWithFastShipping AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with fast shipping option' AS metric_name,
      'no fast shipping' AS data_quality_flag,
    FROM Products AS P
    WHERE
      (
        ARRAY_LENGTH(IFNULL(shipping, [])) > 0
        AND NOT EXISTS(
          SELECT *
          FROM P.shipping
          WHERE
            max_handling_time IS NOT NULL
            AND max_transit_time IS NOT NULL
            AND max_handling_time + max_transit_time <= 3
        ))
      OR (
        ARRAY_LENGTH(IFNULL(shipping, [])) = 0
        AND NOT has_account_level_fast_shipping)
  ),
  OffersWithFreeShipping AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with free shipping' AS metric_name,
      'no free shipping' AS data_quality_flag,
    FROM Products AS P
    WHERE
      (
        ARRAY_LENGTH(IFNULL(shipping, [])) > 0
        AND NOT EXISTS(
          SELECT *
          FROM P.shipping
          WHERE IFNULL(price.amount_micros, 0) = 0
        ))
      OR (
        ARRAY_LENGTH(IFNULL(shipping, [])) = 0
        AND NOT has_account_level_free_shipping)
  ),
  LiaItemsWithNoInventory AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      'LIA: % items disapproved for missing inventory' AS metric_name,
      'LIA: item disapproved for missing inventory' AS data_quality_flag,
    FROM Products
    WHERE
      channel = 'local'
      AND EXISTS(
        SELECT 1
        FROM UNNEST(item_issues) AS e
        WHERE e IN ('Missing inventory data', 'Missing local inventory data')
      )
  ),
  OffersWithLifestyleImages AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with lifestyle image' AS metric_name,
      'no lifestyle images' AS data_quality_flag,
    FROM Products
    WHERE
      ARRAY_LENGTH(IFNULL(lifestyle_image_links, [])) = 0
  ),
  RawDuplicateTitles AS (
    SELECT
      merchant_id,
      channel,
      targeted_country,
      language,
      title,
      COUNT(*) AS duplicate_title_count
    FROM Products
    GROUP BY 1, 2, 3, 4, 5
  ),
  OffersWithDuplicateTitles AS (
    SELECT DISTINCT
      P.merchant_id,
      P.aggregator_id,
      P.channel,
      P.item_id,
      P.targeted_country,
      P.language,
      '% items with duplicate titles' AS metric_name,
      'title is duplicate' AS data_quality_flag,
    FROM Products AS P
    INNER JOIN RawDuplicateTitles AS RDT
      USING (merchant_id, channel, targeted_country, language, title)
    WHERE duplicate_title_count > 1
  ),
  OffersWithCostOfGoodsSold AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      '% items with cost_of_goods_sold' AS metric_name,
      'no cost_of_goods_sold' AS data_quality_flag,
    FROM Products
    WHERE
      IFNULL(cost_of_goods_sold.amount_micros, 0) = 0
  ),
  OffersWithLiaNotEligible AS (
    SELECT DISTINCT
      merchant_id,
      aggregator_id,
      channel,
      item_id,
      targeted_country,
      language,
      'LIA: % eligible items' AS metric_name,
      'LIA not eligible' AS data_quality_flag,
    FROM Products
    WHERE
      channel = 'local'
      AND NOT EXISTS(
        SELECT 1
        FROM UNNEST(destination_statuses) AS ds
        WHERE
          ds.reporting_context = 'LOCAL_INVENTORY_ADS'
          AND targeted_country IN UNNEST(ds.approved_countries)
      )
  ),
  OffersWithTitle15 AS (
    SELECT DISTINCT
      merchant_id, aggregator_id, channel, item_id, targeted_country, language,
      '% items with short title' AS metric_name,
      'title length < 15' AS data_quality_flag
    FROM Products
    WHERE LENGTH(title) < 15
  ),
  OffersWithUsedCondition AS (
    SELECT DISTINCT
      merchant_id, aggregator_id, channel, item_id, targeted_country, language,
      '% items with used condition' AS metric_name,
      'condition is not NEW' AS data_quality_flag
    FROM Products
    WHERE UPPER(IFNULL(condition, 'NEW')) != 'NEW'
  ),
  OffersWithInstallment AS (
    SELECT DISTINCT
      merchant_id, aggregator_id, channel, item_id, targeted_country, language,
      '% items with installment' AS metric_name,
      'no installment' AS data_quality_flag
    FROM Products
    WHERE
      installment IS NULL
      OR TO_JSON_STRING(installment) = 'null'
      OR JSON_VALUE(installment, '$.amount.amount_micros') IS NULL
  ),
  AllMetrics AS (
    SELECT * FROM DisapprovedOffers
    UNION ALL
    SELECT * FROM OffersWithLiaNotEligible
    UNION ALL
    SELECT * FROM OffersWithBrand
    UNION ALL
    SELECT * FROM OffersWithGtin
    UNION ALL
    SELECT * FROM OffersWithDescription500
    UNION ALL
    SELECT * FROM OffersWithTitle30
    UNION ALL
    SELECT * FROM OffersWithColor
    UNION ALL
    SELECT * FROM OffersWithAgeGroup
    UNION ALL
    SELECT * FROM OffersWithGender
    UNION ALL
    SELECT * FROM OffersWithSize
    UNION ALL
    SELECT * FROM OffersWith3AdditionalImages
    UNION ALL
    SELECT * FROM OffersWithCustomLabel
    UNION ALL
    SELECT * FROM OffersWithSalePrice
    UNION ALL
    SELECT * FROM OffersWithItemGroupId
    UNION ALL
    SELECT * FROM OffersWithRobotsIssue
    UNION ALL
    SELECT * FROM OffersWithGenericImages
    UNION ALL
    SELECT * FROM OffersGoodProductTypeDepth
    UNION ALL
    SELECT * FROM OffersWithInvalidGtins
    UNION ALL
    SELECT * FROM OffersWithClicks
    UNION ALL
    SELECT * FROM OffersWithImpressions
    UNION ALL
    SELECT * FROM OffersTargeted
    UNION ALL
    SELECT * FROM OffersWithProductHighlights
    UNION ALL
    SELECT * FROM OffersWithPriceAvailabilityConditionAIU
    UNION ALL
    SELECT * FROM LiaOffersApproved
    UNION ALL
    SELECT * FROM OffersWithShipping
    UNION ALL
    SELECT * FROM LiaItemsWithNoInventory
    UNION ALL
    SELECT * FROM OffersWithLifestyleImages
    UNION ALL
    SELECT * FROM OffersWithShippingSpeed
    UNION ALL
    SELECT * FROM OffersWithFastShipping
    UNION ALL
    SELECT * FROM OffersWithFreeShipping
    UNION ALL
    SELECT * FROM OffersWithDuplicateTitles
    UNION ALL
    SELECT * FROM OffersWithCostOfGoodsSold
    UNION ALL
    SELECT * FROM OffersWithTitle15
    UNION ALL
    SELECT * FROM OffersWithUsedCondition
    UNION ALL
    SELECT * FROM OffersWithInstallment
  )
SELECT
  CURRENT_DATE() AS extraction_date,
  CAST(P.merchant_id AS STRING) AS merchant_id,
  AN.merchant_name,
  CAST(P.aggregator_id AS STRING) AS aggregator_id,
  AN.aggregator_name,
  AN.merchant_name_with_id,
  P.channel,
  P.item_id,
  P.targeted_country,
  P.language,
  P.title,
  P.product_type_lvl1,
  P.product_type_lvl2,
  P.product_type_lvl3,
  P.custom_label_0,
  P.custom_label_1,
  P.custom_label_2,
  P.custom_label_3,
  P.custom_label_4,
  P.brand,
  AM.metric_name,
  AM.data_quality_flag
FROM Products AS P
INNER JOIN AllMetrics AS AM
  USING (
    merchant_id,
    channel,
    item_id,
    targeted_country,
    language)
LEFT JOIN AccountNames AS AN
  USING (merchant_id);

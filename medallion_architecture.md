# StreamBharat Medallion Architecture Pipeline

A Databricks Lakeflow Spark Declarative Pipeline that implements a
**Bronze → Silver → Gold** medallion architecture for StreamBharat's
ad-delivery analytics domain.

## Project Overview

This project transforms raw StreamBharat source tables into trusted,
analytics-ready datasets using Databricks. It starts with the
ad-delivery domain and is designed to expand to CDN costs, users,
subscriptions, content, and watch-time analytics.

The Databricks workspace contains 47 managed source tables across these
business domains. This initial implementation processes the six
ad-delivery tables.

## Architecture

``` text
                    StreamBharat Source Tables
                    workspace.streambharat
                              |
                              v
                    +-------------------+
                    |  BRONZE LAYER     |
                    | Raw source copies |
                    +-------------------+
                              |
                              v
                    +-------------------+
                    |  SILVER LAYER     |
                    | Cleaned + quality |
                    | checked data      |
                    +-------------------+
                              |
                              v
                    +-------------------+
                    |  GOLD LAYER       |
                    | Business metrics  |
                    | and aggregates    |
                    +-------------------+
                              |
                              v
                    Dashboards / Reporting / ML
```

### Catalog and schemas

  ---------------------------------------------------------------------------------
  Layer                   Schema                            Purpose
  ----------------------- --------------------------------- -----------------------
  Bronze                  `workspace.streambharat_bronze`   Raw, as-is source data

  Silver                  `workspace.streambharat_silver`   Cleaned, deduplicated,
                                                            quality-checked data

  Gold                    `workspace.streambharat_gold`     Business-level
                                                            aggregates for
                                                            analytics
  ---------------------------------------------------------------------------------

## Source Tables

The first pipeline iteration ingests these six tables from
`workspace.streambharat`:

  -----------------------------------------------------------------------
  Source table                        Description
  ----------------------------------- -----------------------------------
  `ad_delivery_daily`                 Daily campaign delivery metrics,
                                      including impressions, completions,
                                      and revenue

  `ad_campaign_pacing`                Campaign pacing and budget-related
                                      information

  `ad_cap_violations`                 Records of ad-cap violations

  `ad_genre_violations`               Records of genre-related violations

  `ad_pacing_alerts`                  Campaign pacing alert records

  `ad_pacing_capped_users`            User-level records associated with
                                      ad-cap enforcement
  -----------------------------------------------------------------------

## Medallion Layers

### 1. Bronze --- Raw ingestion

**Target:** `workspace.streambharat_bronze`

The Bronze layer stores raw copies of the six source tables. The goal is
to preserve source data with minimal transformation so it can be audited
and reprocessed later.

  Table                        Materialized rows
  -------------------------- -------------------
  `ad_delivery_daily`                        709
  `ad_campaign_pacing`                        12
  `ad_cap_violations`                        510
  `ad_genre_violations`                    2,862
  `ad_pacing_alerts`                         709
  `ad_pacing_capped_users`                 5,749

### 2. Silver --- Cleaning and data quality

**Target:** `workspace.streambharat_silver`

The Silver layer prepares reliable data for analytics. Transformations
include:

-   Removing duplicate records using the appropriate business or record
    keys.
-   Checking required identifiers such as `campaign_id`, `user_id`, and
    `impression_id` for null values.
-   Validating date fields.
-   Enforcing non-negative values for impressions, revenue, and other
    numeric metrics.
-   Applying pipeline data-quality expectations. Critical records are
    dropped when they violate configured rules (`expect_or_drop`);
    advisory rules can issue warnings.

An example advisory check is that completions should not exceed
impressions. The exact expectation applied depends on the dataset and
its business rules.

### 3. Gold --- Business aggregates

**Target:** `workspace.streambharat_gold`

The Gold layer contains analytics-ready outputs designed for dashboards,
reporting, and machine-learning use cases.

The initial outputs include:

-   **Campaign performance:** daily and overall campaign-level
    performance.
-   **Completion rate:** completed views relative to impressions, where
    applicable.
-   **Pacing and budget usage:** campaign pacing/budget summaries joined
    with delivered results.
-   **Violation analysis:** ad-cap and genre violation counts grouped by
    campaign.

These outputs help answer questions such as:

-   Which campaigns generated the highest revenue?
-   How many impressions and completions did each campaign deliver?
-   What was each campaign's completion rate?
-   Which campaigns had pacing or budget concerns?
-   How many ad-cap or genre violations were recorded per campaign?

## Validation and Results

The pipeline was validated before materialization:

1.  A dry run completed successfully with no reported issues.
2.  The full pipeline update completed.
3.  All 17 Bronze, Silver, and Gold datasets were materialized.
4.  Gold aggregates were cross-checked against the raw source data.

### Verified source-to-Gold totals

  Metric                Verified value
  ------------------- ----------------
  Total revenue              ₹7,973.47
  Total impressions             41,981
  Campaign count                    12

The cross-check confirmed that the Gold revenue, impression, and
campaign totals matched the source data. In the sample Gold output,
campaign `CMP007` led with ₹2,448.60 in delivered revenue and an 82%
completion rate.

> These figures describe the dataset and pipeline run at the time of
> validation. They may change when source data is updated and the
> pipeline is run again.

## Technology Stack

-   **Databricks** --- data engineering and pipeline workspace
-   **Lakeflow Spark Declarative Pipelines** --- declarative pipeline
    orchestration and dataset materialization
-   **Apache Spark** --- distributed data processing
-   **SQL / PySpark** --- transformations and analytical processing
-   **Medallion architecture** --- Bronze, Silver, and Gold data
    organization

## Project Structure

The pipeline transformations are organized by layer:

``` text
transformations/
├── bronze/
│   ├── ... source ingestion definitions
├── silver/
│   ├── ... cleaning and data-quality definitions
└── gold/
    ├── ... business aggregate definitions
```

The implementation contains 17 source files across the three layer
directories. Individual file names and transformation logic should be
checked in the Databricks workspace, as they are not listed in this
project summary.

## How to Run

1.  Open the Databricks workspace.
2.  Open **StreamBharat Medallion Pipeline**.
3.  Review the source references and target schemas.
4.  Run a validation or dry run first.
5.  If validation succeeds, start a pipeline update.
6.  Review the event log and dataset results.
7.  Query the Gold datasets for reporting and analysis.

Example SQL to inspect a Gold table (replace the placeholder with the
actual Gold dataset name):

``` sql
SELECT *
FROM workspace.streambharat_gold.<gold_table_name>
LIMIT 20;
```

## Future Enhancements

The pipeline is structured to expand incrementally into the other
StreamBharat data domains:

-   **CDN costs:** delivery cost analysis, cost per GB, and cost trends.
-   **Users:** daily active users (DAU), user engagement, and user
    segmentation.
-   **Subscriptions:** monthly recurring revenue (MRR), subscription
    growth, and churn.
-   **Content:** content performance and genre-level analysis.
-   **Watch-time:** viewing duration, completion behavior, and
    engagement trends.

Each new domain can follow the same Bronze → Silver → Gold pattern:

1.  Ingest source tables into Bronze.
2.  Clean, deduplicate, and validate data in Silver.
3.  Build business metrics and aggregates in Gold.

## Key Learning Outcomes

-   Understanding how a medallion architecture organizes a lakehouse.
-   Building declarative data pipelines in Databricks.
-   Separating raw ingestion from data cleaning and business
    transformations.
-   Applying data-quality expectations in a pipeline.
-   Creating analytics-ready aggregate datasets.
-   Validating pipeline outputs against source data.
-   Designing a pipeline that can scale across multiple business
    domains.

## Summary

The StreamBharat Medallion Architecture Pipeline establishes a working
Bronze, Silver, and Gold data flow for the ad-delivery domain. It
ingests six source tables, applies cleaning and data-quality rules, and
produces business-level campaign, pacing, and violation aggregates. The
pipeline update completed successfully, all 17 datasets were
materialized, and key Gold totals matched the source data.

------------------------------------------------------------------------

**Project:** StreamBharat Medallion Architecture Pipeline\
**Platform:** Databricks\
**Pipeline type:** Lakeflow Spark Declarative Pipeline\
**Architecture:** Bronze → Silver → Gold

# StreamBharat --- OTT Streaming Analytics Platform

An end-to-end Data Engineering project that transforms OTT streaming
data into actionable business insights using **Databricks, PySpark,
Apache Spark, Delta Lake and SQL**.

![Project
Status](https://img.shields.io/badge/Status-In%20Progress-orange)
![Python](https://img.shields.io/badge/Python-3.10%2B-blue) ![Apache
Spark](https://img.shields.io/badge/Apache%20Spark-3.5-orange)
![Databricks](https://img.shields.io/badge/Platform-Databricks-red)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Enabled-blue)
![SQL](https://img.shields.io/badge/SQL-Spark%20SQL-lightgrey)

## 1. Project Overview

StreamBharat is a simulated Indian OTT streaming platform offering
movies, web series and live cricket in eight Indian languages.

The platform has: - 3 crore registered users in its business scenario. -
A free subscription tier supported by advertisements. - Two paid
subscription plans. - Movies, web series and live cricket content. -
Multiple content partners and regional licensing agreements.

The objective of this project is to build a scalable data engineering
and analytics platform that processes streaming, user engagement,
subscription, advertisement and CDN data.

The project focuses on building reliable data pipelines, transforming
raw data into analytics-ready datasets, monitoring business performance
and developing machine learning solutions.

**Dataset note:** The provided training dataset is a sample containing
approximately 2,500 accounts, not the platform's entire 3-crore user
base.

[StreamBharatDataset](https://drive.google.com/drive/folders/1mW0wyqthtNqocBWyWAgTe6RchHzH1grW?usp=drive_link)

## 2. Technology Stack

  Technology             Purpose
  ---------------------- ----------------------------------------------
  Python                 Data engineering and application logic
  PySpark                Distributed data processing
  Apache Spark           Large-scale data processing
  Spark SQL              Analytical queries and transformations
  Databricks             Cloud-based development environment
  Delta Lake             Reliable data storage and table management
  Structured Streaming   Incremental and streaming data processing
  Apache Kafka           Event streaming concepts and integration
  PostgreSQL             Relational database concepts and integration
  Apache Airflow         Workflow orchestration
  Spark MLlib            Machine learning and recommendation systems
  Git & GitHub           Version control and project management

## 3. Architecture

The project follows the **Medallion Architecture**.

``` text
              SOURCE DATA
                    |
       +------------+------------+
       |            |            |
     Users       Playback     Billing
       |          Events      Events
       |            |            |
       +------------+------------+
                    |
             DATA INGESTION
                    |
              BRONZE LAYER
           Raw Data in Delta
                    |
             DATA CLEANING
                    |
              SILVER LAYER
       Cleaned and Transformed Data
                    |
          BUSINESS TRANSFORMATIONS
                    |
               GOLD LAYER
          Analytics-Ready Tables
                    |
       +------------+-------------+
       |            |             |
    Analytics   Dashboards       ML
       |            |             |
   KPIs/Revenue  Business     Recommendations
   Engagement    Reporting    Churn Prediction
```

### Medallion Layers

**Bronze Layer** - Ingest raw source datasets. - Preserve original
records. - Maintain source information. - Support incremental ingestion.

**Silver Layer** - Remove duplicates. - Correct timestamps. - Handle
missing and invalid records. - Standardize data. - Apply business
transformation rules.

**Gold Layer** - Generate business-level aggregations. - Build
analytical datasets. - Calculate engagement and revenue metrics. -
Prepare datasets for reporting and machine learning.

## 4. Dataset Description

The project uses a simulated OTT dataset containing approximately 36 MB
of source data.

  Dataset               Description
  --------------------- -------------------------------------------
  Users / Profiles      User registration and profile information
  Subscription Events   Subscription lifecycle and payment events
  Gateway Settlements   Payment gateway settlement records
  Catalog               Nested content metadata
  Licences              Regional content licensing information
  Playback Events       Video playback and player activity
  Search Logs           User search activity
  Ad Campaigns          Advertising campaign information
  Ad Breaks             Advertisement break information
  Ad Impressions        Advertisement delivery records
  CDN Logs              Content delivery network access logs
  Ratings               User content ratings

Additional reference datasets include: - Content partners - CDN rates
and edge mappings - Genre mappings - City-to-state mappings -
Subscription plans - Published business metrics

**Dataset coverage:** - Subscription events: From May 2025. - Playback,
search and advertisement data: July--October 2026. - CDN logs: September
2026.

The dataset also includes a README and an OTT streaming simulator for
streaming exercises.

## 5. Project Modules --- 20 Engineering Tasks

The project is divided into six implementation phases.

### Phase 1: Data Ingestion and Processing

  -----------------------------------------------------------------------
  Question                Task                    Key Concepts
  ----------------------- ----------------------- -----------------------
  Q1                      Nested Content Catalog  Nested JSON,
                          Ingestion               StructType, ArrayType,
                                                  Explode

  Q2                      Playback Event Cleaning Deduplication,
                                                  Timestamp Correction

  Q3                      CDN Log Processing      Regex, Log Parsing,
                                                  Quarantine

  Q4                      Incremental Data        Structured Streaming,
                          Ingestion               Checkpoints, Delta
  -----------------------------------------------------------------------

### Phase 2: Engagement and Data Modelling

  -----------------------------------------------------------------------
  Question                Task                    Key Concepts
  ----------------------- ----------------------- -----------------------
  Q5                      Viewing Sessions and    Window Functions,
                          Watch Time              Sessionization

  Q6                      Subscription Lifecycle  Event-to-State
                                                  Modelling

  Q7                      Search Analytics and    Text Processing,
                          Content Gaps            Levenshtein

  Q8                      Content History and     SCD Type 2, Time Travel
                          Licences                

  Q9                      Active User Analytics   DAU, WAU, MAU,
                                                  Stickiness
  -----------------------------------------------------------------------

### Phase 3: Business Analytics

  Question   Task
  ---------- ----------------------------------------
  Q10        Regional Top 10 Content
  Q11        Subscriber Cohorts and Monthly Revenue
  Q12        Account Sharing Detection
  Q13        Advertisement Delivery and Revenue
  Q14        Spark Performance Optimization
  Q15        Content Partner Royalty Calculation

### Phase 4: Machine Learning

  -----------------------------------------------------------------------
  Question                Task                    Key Concepts
  ----------------------- ----------------------- -----------------------
  Q16                     Recommendation System   ALS, Collaborative
                                                  Filtering

  Q20                     Subscriber Churn        Feature Engineering,
                          Prediction              MLlib, Classification
  -----------------------------------------------------------------------

### Phase 5: Real-Time Data Engineering

  -----------------------------------------------------------------------
  Question                Task                    Key Concepts
  ----------------------- ----------------------- -----------------------
  Q17                     Real-Time Trending      Streaming Windows,
                          Content                 Watermarks

  Q18                     Live Advertisement      Stateful Streaming,
                          Pacing                  Frequency Capping
  -----------------------------------------------------------------------

### Phase 6: Data Quality and Testing

  Question   Task
  ---------- -----------------------------------------
  Q19        Data Quality and Kids-Safety Validation

## 6. Repository Structure

``` text
StreamBharat-OTT-Analytics/
│
├── notebooks/
│   ├── 00_Dataset_Exploration
│   ├── 01_Q1_Content_Catalog
│   ├── 02_Q2_Playback_Cleaning
│   ├── 03_Q3_CDN_Parsing
│   ├── 04_Q4_Incremental_Ingestion
│   ├── 05_Q5_Sessions_Watch_Time
│   ├── 06_Q6_Subscription_Lifecycle
│   ├── 07_Q7_Search_Content_Gaps
│   └── ...
│
├── src/
│   ├── ingestion/
│   ├── transformations/
│   ├── engagement/
│   ├── revenue/
│   ├── ads/
│   ├── streaming/
│   ├── quality/
│   └── ml/
│
├── tests/
│
├── docs/
│
├── README.md
└── .gitignore
```

The notebooks contain question-wise implementations. Supporting Python
modules, tests and documentation are organized separately as the project
develops.

## 7. Development Environment

The primary development environment is **Databricks Free Edition**.

Recommended technology versions from the project setup:

-   Python 3.10+
-   Java 17
-   PySpark 3.5.x
-   Delta Lake 3.x
-   PostgreSQL 16

### Databricks Setup

1.  Create a Databricks Free Edition workspace.
2.  Create a Unity Catalog volume.
3.  Upload the dataset ZIP file.
4.  Create a Python notebook.
5.  Use Serverless compute.
6.  Clone this GitHub repository using Databricks Git folders.
7.  Execute notebooks in question order.

### Dataset Storage

The source dataset is stored in a Databricks Unity Catalog volume.

Example path:

``` text
/Volumes/workspace/default/streambharat_files/
```

The dataset ZIP is intentionally kept outside GitHub.

## 8. Execution Workflow

Follow this sequence:

1.  Explore the source datasets.
2.  Understand schemas and data quality.
3.  Ingest raw data into Bronze.
4.  Clean and transform data into Silver.
5.  Generate business-ready Gold tables.
6.  Validate output using Spark SQL and PySpark.
7.  Implement analytics and machine learning.
8.  Test the pipeline and document results.

Each question is implemented and validated before proceeding to
dependent questions.

## 9. Key Learning Outcomes

This project provides practical experience in:

-   Building end-to-end data engineering pipelines.
-   Working with nested JSON and semi-structured data.
-   Distributed processing using PySpark.
-   Implementing Delta Lake tables and transformations.
-   Building incremental ingestion pipelines.
-   Applying advanced Spark SQL and window functions.
-   Designing analytical data models.
-   Processing streaming events.
-   Optimizing Spark workloads.
-   Building recommendation and churn prediction models.
-   Implementing data quality and testing practices.
-   Managing projects using Git and GitHub.

## 10. Current Project Status

**Project status: Work in Progress**

Implementation is being developed question by question using Databricks
Free Edition.

  Component                 Status
  ------------------------- ----------------
  Databricks workspace      Completed
  Unity Catalog volume      Completed
  Dataset upload            Completed
  GitHub integration        Configured
  Question-wise notebooks   In development
  Q1--Q20 implementation    In progress
  End-to-end pipeline       Planned

## 11. Important Notes

-   The project uses a simulated OTT dataset for educational purposes.
-   The provided dataset represents a sample of the larger platform
    scenario.
-   The dataset is stored separately in Databricks and is not included
    in this repository.
-   Some external integrations, including Kafka and PostgreSQL, may
    require separate environments.
-   Databricks Free Edition has compute and connectivity limitations;
    streaming implementations may require adaptations.
-   This is a learning and portfolio project, not a production OTT
    platform.

## 12. Author

**Sourabh Patil**

Data Engineering \| Python \| SQL \| PySpark \| Apache Spark \|
Databricks





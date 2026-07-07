# Real-Time Social Media Analytics Platform & Data Engineering Capstone


##  1. Architecture Overview

This project simulates a highly scalable social media platform infrastructure. It ingests, buffers, transforms, enriches, aggregates, and serves data from live telemetry events directly down to executive metrics dashboards.

+------------------+     +----------------+     +----------------------------+     +------------------+     +------------------+
|  Python Event    | ──► |  Apache Kafka  | ──►  |  PySpark Structured        | ──►  | Snowflake Cloud  | ──►  | Power BI Live    |
|  Simulator       |     |  Event Buffer  |     |  Streaming Engine          |     | Data Warehouse   |     | DirectQuery UI   |
+------------------+     +----------------+     +----------------------------+     +------------------+     +------------------+

* **Ingestion Layer:** Custom Python multi-threaded traffic simulator generating `>1,000 events/min` containing live telemetry payloads (`POST_CREATED`, `LIKE`, `COMMENT`, etc.).
* **Streaming Protocol:** Apache Kafka clusters providing durable decoupling, offset management, and low-latency queuing.
* **Distributed Compute:** Apache Spark (PySpark Structured Streaming) consuming raw frames, checking quality boundaries, running event-time sliding windows, and executing custom scoring engines.
* **Analytical Cloud Layer:** Snowflake Data Cloud handling decoupled compute/storage scaling mapped over `RAW`, `CURATED`, and `ANALYTICS` data schemas.
* **Real-Time Dataviz:** Power BI Desktop using live `DirectQuery` gateways to reflect immediate stream adjustments.

## 2. Repository Directory Structure

```text
CAPSTONE/
├── .vscode/
├── analytics_scripts/          # Spark analytics script deployment outputs
│   ├── COMMENT_SENTIMENT.png
│   ├── CURATED_EVENTS.png
│   ├── TRENDING_HASHTAGS.png
│   └── VIRAL_POSTS.png
├── dags/                       # Apache Airflow orchestration pipelines
│   ├── churn_project/
│   ├── dags_image/
│   ├── q1_first_pipeline.py
│   ├── q2_dynamic_mapping.py
│   ├── q3_branching_workflow.py
│   ├── q4_qmail_notification.py
│   ├── q5_snowflake_etl.py
│   ├── q6_api_data_ingestion.py
│   ├── q8_airflow_dbt_orchestration.py
│   ├── q9_fraud_daily_dag.py
│   └── q10_final_production.py
├── data/                       # Local static files and transactional datasets
├── logs/                       # Automated component logging output
├── plugins/                    # Custom Airflow plugin hooks
├── scripts/                    # Core development query packages
├── Dashboard_Development.pbit  # Power BI presentation template
├── docker-compose.yml          # Container infrastructure services configuration
├── dockerfile                  # Custom execution environment definition
├── phase4_answer.md            # Documented theoretical responses
├── requirements.txt            # System dependency manifest generated via pip freeze
└── Sample_event_payloads.md    # Reference validation event payload samples

### 3. Phase Implementation Summary

* **Phase 1 & 2: SQL Analytics & Advanced Pandas**
  * Developed executive fraud reporting schemas in Snowflake using CTEs, window functions (`RANK()`, `ROW_NUMBER()`), and anomalous transaction views (`VW_HIGH_RISK_TRANSACTIONS`).
  * Processed customer churn data using Python Pandas, engineering customer risk scoring matrices and calculating Customer Lifetime Value (CLV).

* **Phase 3: Airflow & dbt Pipeline Orchestration**
  * Built scheduled DAG workflows with parallel dynamic task mapping, failure notification loops, and conditional branching (`BranchPythonOperator`).
  * Structured an end-to-end dbt project creating staging, intermediate, and dimensional models to serve a production star schema.

* **Phase 4: Distributed Infrastructure Architecture**
  * Resolved advanced data engineering requirements covering Apache NiFi backpressure limits, Kafka consumer partition rebalancing, and Spark 15-minute streaming watermarks.

* **Phase 5: End-to-End Real-Time Analytics Platform**
  * **Event Simulator:** Engineered a Python framework generating `>1,000 events/min` to model traffic and viral spikes.
  * **PySpark Streaming:** Consumed Kafka streams, validated schema parameters, and enriched live data with Snowflake dimensions (`USER_DIM`, `POST_DIM`).
  * **Metrics & Analytics:** Implemented real-time sliding windows for trending hashtags and complex event processing for viral alerts (over 500 likes within 5 minutes). Evaluated engagement using a custom weighted scoring framework.

---

### 4. Business Intelligence Delivery

The analytics presentation layer connects to the Snowflake production schemas using DirectQuery mode, forcing real-time updates every 30 seconds:

* **Engagement Dashboard:** Tracks interactions over continuous, shifting event-time windows.
* **Viral Content Dashboard:** Isolates rapid spikes in metrics to trigger operational warnings.
* **Influencer Dashboard:** Profiles and ranks creators using the real-time engagement scoring model.

### 5. Quickstart Deployment Guide

#### Prerequisites
#### Setup Instructions

1. **Deploy Containers:**
docker-compose up -d --build

2. **Run Event Simulator:
python scripts/python/social_media_simulator.py

3. **Start Spark Streaming Processor:
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 scripts/python/spark_processor.py

4. **Initialize Visualizations:
Open Dashboard_Development.pbit in Power BI Desktop, input connection credentials, and select DirectQuery mode to view live data streams.
<div align="center">

# ✈️ Flight Price Analytics Pipeline
## Spark + Airflow + PostgreSQL ETL System

*Production-Grade Batch Processing for Flight Pricing Intelligence*

---

[![Apache Spark](https://img.shields.io/badge/Apache_Spark-ETL-E25A1C?style=flat-square&logo=apachespark)]()
[![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-Orchestration-017CEE?style=flat-square&logo=apacheairflow)]()
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Analytics-4169E1?style=flat-square&logo=postgresql)]()
[![Python](https://img.shields.io/badge/Python-3.8+-3776AB?style=flat-square&logo=python)]()

</div>

---

## 📋 Table of Contents

- [Overview](#-overview)
- [Pipeline Architecture](#-pipeline-architecture)
- [Execution Flow](#-execution-flow)
- [Airflow DAG Details](#-airflow-dag-details)
- [KPI Definitions](#-kpi-definitions-and-computation-logic)
- [Loading Strategy](#-loading-strategy-idempotent-upsert)
- [Design Decisions](#️-key-design-decisions)
- [Challenges & Solutions](#-challenges-and-solutions)
- [Production Readiness](#-production-readiness-considerations)
- [Final Outcome](#-final-outcome)

---

## 📌 Overview

This project implements a production-style batch ETL pipeline for processing flight pricing data. The pipeline:

<table>
<tr>
<td width="50%">

**Core Capabilities:**
- Ingests raw CSV flight data
- Performs schema validation
- Transforms and enriches the dataset using Apache Spark
- Loads curated data into PostgreSQL analytics tables

</td>
<td width="50%">

**Advanced Features:**
- Computes business KPIs
- Uses idempotent loading via `ON CONFLICT DO UPDATE`
- Orchestrated using Apache Airflow
- Production-grade error handling

</td>
</tr>
</table>

---

## 🏗 Pipeline Architecture

### High-Level Architecture

```
┌─────────────────┐
│ Raw CSV Files   │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Airflow DAG    │ (Orchestration Layer)
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│ Ingestion Layer │ (CSV → Staging)
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│Schema Validation│ (Data Quality Gate)
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│ Spark Transform │ (Distributed Processing)
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│Analytics Layer  │ (PostgreSQL)
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   KPI Tables    │ (Business Metrics)
└─────────────────┘
```

---

### Data Layers

<table>
<tr>
<th width="20%">Layer</th>
<th width="40%">Purpose</th>
<th width="40%">Contents</th>
</tr>
<tr>
<td><strong>1️⃣ Raw Layer</strong></td>
<td>Source data ingestion</td>
<td>
• Flight price CSV files<br>
• External source data
</td>
</tr>
<tr>
<td><strong>2️⃣ Staging Layer</strong></td>
<td>Intermediate processing</td>
<td>
• Cleaned and validated data<br>
• Temporary holding before transformation
</td>
</tr>
<tr>
<td><strong>3️⃣ Analytics Layer</strong></td>
<td>Curated analytics-ready data</td>
<td>
• <code>analytics.flight_prices</code><br>
• <code>analytics.avg_fare_by_airline</code><br>
• <code>analytics.booking_count_by_airline</code><br>
• <code>analytics.seasonal_fare_stats</code><br>
• <code>analytics.popular_routes</code>
</td>
</tr>
</table>

---

## 🔄 Execution Flow

The pipeline runs through a single Airflow DAG:

<div align="center">

**`flight_price_ingestion_dag`**

</div>

### Execution Order

```
start
  │
  ▼
ingest_csv_to_mysql
  │
  ▼
run_schema_checks
  │
  ▼
transformation_and_loading
  │
  ▼
end
```

---

## 🛠 Airflow DAG Details

### DAG Configuration

```python
with DAG(
    dag_id="flight_price_ingestion_dag",
    schedule_interval="@once",
    catchup=False,
    tags=["ingestion", "schema_validation", "transformation_and_loading"],
)
```

---

### Task Descriptions

#### 1️⃣ start (EmptyOperator)

Marks the beginning of the DAG.

---

#### 2️⃣ ingest_csv_to_mysql

<table>
<tr>
<th width="30%">Attribute</th>
<th width="70%">Details</th>
</tr>
<tr>
<td><strong>Callable</strong></td>
<td><code>ingest_csv</code></td>
</tr>
<tr>
<td><strong>Purpose</strong></td>
<td>
• Reads raw CSV files<br>
• Performs initial cleaning<br>
• Loads data into staging layer
</td>
</tr>
<tr>
<td><strong>Key Responsibilities</strong></td>
<td>
• Adds <code>batch_id</code><br>
• Adds ingestion timestamp<br>
• Prepares data for validation
</td>
</tr>
</table>

---

#### 3️⃣ run_schema_checks

<table>
<tr>
<th width="30%">Attribute</th>
<th width="70%">Details</th>
</tr>
<tr>
<td><strong>Callable</strong></td>
<td><code>run_schema_checks</code></td>
</tr>
<tr>
<td><strong>Purpose</strong></td>
<td>
• Ensures required columns exist<br>
• Validates data types<br>
• Detects nulls in critical fields<br>
• Prevents corrupt data from moving downstream
</td>
</tr>
</table>

**This acts as a data quality gate.**

---

#### 4️⃣ transformation_and_loading

<table>
<tr>
<th width="30%">Attribute</th>
<th width="70%">Details</th>
</tr>
<tr>
<td><strong>Callable</strong></td>
<td><code>transformation_step</code></td>
</tr>
<tr>
<td><strong>Description</strong></td>
<td>This is the <strong>core transformation logic</strong>.</td>
</tr>
</table>

**Responsibilities:**

<table>
<tr>
<th>Phase</th>
<th>Actions</th>
</tr>
<tr>
<td><strong>Column Standardization</strong></td>
<td>
• <code>base_fare_bdt</code> → <code>base_fare</code><br>
• <code>tax_surcharge_bdt</code> → <code>tax_surcharge</code><br>
• <code>total_fare_bdt</code> → <code>total_fare</code>
</td>
</tr>
<tr>
<td><strong>Derived Columns</strong></td>
<td>
• <code>travel_date</code><br>
• <code>season</code><br>
• <code>is_peak_season</code>
</td>
</tr>
<tr>
<td><strong>Curated Load</strong></td>
<td>
Loads transformed data into:<br>
<code>analytics.flight_prices</code>
</td>
</tr>
<tr>
<td><strong>KPI Computation</strong></td>
<td>
Triggers calculation and loading of:<br>
• Average Fare by Airline<br>
• Booking Count by Airline<br>
• Seasonal Fare Statistics<br>
• Popular Routes
</td>
</tr>
</table>

---

## 📊 KPI Definitions and Computation Logic

All KPIs are computed from:

<div align="center">

**`analytics.flight_prices`**

</div>

---

### 1️⃣ Average Fare by Airline

<table>
<tr>
<th width="30%">Aspect</th>
<th width="70%">Details</th>
</tr>
<tr>
<td><strong>Business Question</strong></td>
<td>Which airlines charge higher fares on average?</td>
</tr>
<tr>
<td><strong>Logic</strong></td>
<td>
<pre><code>df.groupBy("airline") \
  .agg(avg("total_fare").alias("avg_total_fare"))</code></pre>
</td>
</tr>
<tr>
<td><strong>Target Table</strong></td>
<td><code>analytics.avg_fare_by_airline</code></td>
</tr>
</table>

---

### 2️⃣ Booking Count by Airline

<table>
<tr>
<th width="30%">Aspect</th>
<th width="70%">Details</th>
</tr>
<tr>
<td><strong>Business Question</strong></td>
<td>Which airlines receive the most bookings?</td>
</tr>
<tr>
<td><strong>Logic</strong></td>
<td>
<pre><code>df.groupBy("airline") \
  .agg(count("*").alias("booking_count"))</code></pre>
</td>
</tr>
<tr>
<td><strong>Target Table</strong></td>
<td><code>analytics.booking_count_by_airline</code></td>
</tr>
</table>

---

### 3️⃣ Seasonal Fare Statistics

<table>
<tr>
<th width="30%">Aspect</th>
<th width="70%">Details</th>
</tr>
<tr>
<td><strong>Business Question</strong></td>
<td>How do fares behave during peak vs off-peak seasons?</td>
</tr>
<tr>
<td><strong>Logic</strong></td>
<td>
<pre><code>df.groupBy("season") \
  .agg(
      avg("total_fare").alias("avg_fare"),
      min("total_fare").alias("min_fare"),
      max("total_fare").alias("max_fare")
  )</code></pre>
</td>
</tr>
<tr>
<td><strong>Target Table</strong></td>
<td><code>analytics.seasonal_fare_stats</code></td>
</tr>
</table>

---

### 4️⃣ Popular Routes

<table>
<tr>
<th width="30%">Aspect</th>
<th width="70%">Details</th>
</tr>
<tr>
<td><strong>Business Question</strong></td>
<td>What are the most frequently booked routes?</td>
</tr>
<tr>
<td><strong>Logic</strong></td>
<td>
<pre><code>df.groupBy("origin", "destination") \
  .agg(count("*").alias("booking_count"))</code></pre>
</td>
</tr>
<tr>
<td><strong>Target Table</strong></td>
<td><code>analytics.popular_routes</code></td>
</tr>
</table>

---

## 🔁 Loading Strategy (Idempotent Upsert)

### Evolution

<table>
<tr>
<th width="50%">Initial Approach</th>
<th width="50%">Upgraded Approach</th>
</tr>
<tr>
<td>
<code>DELETE WHERE batch_id = X</code><br>
→ <code>APPEND</code>
</td>
<td>
<code>INSERT ... ON CONFLICT (...) DO UPDATE</code>
</td>
</tr>
</table>

### Benefits

<table>
<tr>
<td width="50%">

**Reliability:**
- ✓ Idempotent DAG reruns
- ✓ Prevents duplicates
- ✓ Safe for reprocessing

</td>
<td width="50%">

**Best Practices:**
- ✓ Industry-standard warehouse pattern
- ✓ Avoids full-table deletes
- ✓ Production-grade reliability

</td>
</tr>
</table>

---

## ⚙️ Key Design Decisions

<table>
<tr>
<th width="40%">Decision</th>
<th width="60%">Reason</th>
</tr>
<tr>
<td>Separate staging and analytics layers</td>
<td>Clear separation of concerns</td>
</tr>
<tr>
<td>Batch ID tracking</td>
<td>Traceability and debugging</td>
</tr>
<tr>
<td>Modular loaders</td>
<td>Clean, reusable code</td>
</tr>
<tr>
<td>Orchestrator function</td>
<td>Simplifies Airflow integration</td>
</tr>
<tr>
<td>Upsert instead of delete+append</td>
<td>Production-grade reliability</td>
</tr>
</table>

---

## 🚧 Challenges and Solutions

### 1️⃣ Spark + Postgres Upsert Limitation

<table>
<tr>
<th width="30%">Problem</th>
<th width="70%">Spark <code>.write.jdbc()</code> does not support <code>ON CONFLICT</code>.</th>
</tr>
<tr>
<td><strong>Solution</strong></td>
<td>
1. Write to temporary table<br>
2. Execute SQL upsert using SQLAlchemy<br>
3. Drop temporary table after merge
</td>
</tr>
</table>

---

### 2️⃣ Ensuring Idempotency

<table>
<tr>
<th width="30%">Problem</th>
<th width="70%">Re-running DAG could duplicate records.</th>
</tr>
<tr>
<td><strong>Solution</strong></td>
<td>
Introduced:<br>
• Unique constraints<br>
• <code>ON CONFLICT DO UPDATE</code>
</td>
</tr>
</table>

---

### 3️⃣ Schema Alignment Issues

<table>
<tr>
<th width="30%">Problem</th>
<th width="70%">Column mismatches between Spark and Postgres.</th>
</tr>
<tr>
<td><strong>Solution</strong></td>
<td>
• Explicit column selection<br>
• Controlled renaming<br>
• Consistent data type casting
</td>
</tr>
</table>

---

### 4️⃣ Centralizing Transformation Logic

<table>
<tr>
<th width="30%">Problem</th>
<th width="70%">Transformation scattered across functions.</th>
</tr>
<tr>
<td><strong>Solution</strong></td>
<td>
Created:<br>
<code>def transformation_step():</code><br><br>
This:<br>
• Orchestrates all transformation logic<br>
• Simplifies DAG task definition<br>
• Improves maintainability
</td>
</tr>
</table>

---

## 🚀 Production Readiness Considerations

If scaling further:

<table>
<tr>
<td width="50%">

**Infrastructure:**
- S3 or cloud storage for raw layer
- Delta Lake or Apache Iceberg
- Partitioned analytics tables

</td>
<td width="50%">

**Operations:**
- Data quality monitoring (Great Expectations)
- SLA monitoring in Airflow
- CI/CD deployment

</td>
</tr>
</table>

---

## 🎯 Final Outcome

This project demonstrates:

<table>
<tr>
<td width="50%">

**Architecture & Design:**
- ✓ Structured batch ETL design
- ✓ Layered data architecture
- ✓ KPI-driven analytics modeling
- ✓ Idempotent loading strategy

</td>
<td width="50%">

**Technical Implementation:**
- ✓ Airflow orchestration
- ✓ Spark-based distributed transformations
- ✓ PostgreSQL analytics storage
- ✓ Production-grade error handling

</td>
</tr>
</table>

<div align="center">

### Suitable For

This is a production-style data engineering pipeline suitable for:

**Data Engineer roles** • **Analytics Engineer roles** • **Cloud Data Platforms** • **Real-world ETL systems**

</div>

---

<div align="center">

**Pipeline Version:** 1.0.0  
**Last Updated:** January 2025  
**Status:** Production-Ready

---

*For detailed implementation, refer to source code and configuration files*

</div>
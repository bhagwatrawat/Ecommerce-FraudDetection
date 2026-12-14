# Ecommerce-FraudDetection
# 🛒 Real-Time E-Commerce Fraud Detection on Azure

A personal Azure Data Engineering project combining **batch ingestion and real-time streaming** to identify suspicious e-commerce transactions and visualize trends in Power BI.

I built this project to practice using Azure Data Factory, Azure Databricks, ADLS Gen2, Event Hubs, PySpark Structured Streaming, Delta Lake and Power BI together.

## 🎯 Project Overview

An e-commerce business needs to understand purchases as they happen and identify unusual customer activity. I built two data flows:

- **Batch:** Azure Data Factory ingests product and user data from the [DummyJSON API](https://dummyjson.com/) into ADLS Gen2.
- **Streaming:** A Python script generates synthetic orders and sends them to Azure Event Hubs. Databricks processes these events and flags suspicious transactions.

> This is a learning project using synthetic transactions and rule-based alerts, not a production fraud model.

## 🛠 Tech Stack

| Tool | Purpose |
|---|---|
| Azure Data Factory | REST API ingestion |
| ADLS Gen2 | Raw data storage |
| Azure Event Hubs | Streaming event ingestion |
| Python | Simulated transaction producer |
| Azure Databricks + PySpark | Batch and streaming transformations |
| Delta Lake | Bronze, Silver, Gold tables |
| Power BI | Fraud dashboard |

## 🏗 Architecture

```mermaid
flowchart TD
 API[DummyJSON Products & Users] --> ADF[Azure Data Factory]
 ADF --> ADLS[ADLS Gen2]
 ADLS --> DIM[Databricks: Dimensions]
 PY[Python Transaction Generator] --> EH[Event Hubs]
 EH --> BR[Bronze Delta Transactions]
 BR --> SI[Silver: Validate & Deduplicate]
 DIM --> EN[Enrich Transactions]
 SI --> EN
 EN --> GO[Gold: Fraud Rules & KPIs]
 GO --> BI[Power BI Dashboard]
```

## 🔄 How the Pipeline Works

### 1. Batch data ingestion

ADF calls DummyJSON product and user REST endpoints and stores JSON in ADLS. Databricks flattens the JSON and prepares customer and product dimension tables.

### 2. Streaming transactions

A Python producer creates fake purchases with `transaction_id`, `customer_id`, `product_id`, `transaction_amount`, `device_id`, `ip_address`, and `event_time`. Events go to Azure Event Hubs and are consumed by Databricks Structured Streaming.

### 3. Bronze layer

Incoming events are stored in a Delta table along with ingestion metadata. This preserves source events for troubleshooting.

### 4. Silver layer

PySpark validates transaction fields, quarantines invalid rows, deduplicates transaction IDs, uses watermarking for late events, and enriches purchases with customer and product information.

### 5. Gold layer

Rule-based checks produce fraud scores and alerts. Gold tables/views provide KPIs for reporting.

## 🚨 Example Fraud Rules

| Rule | Example check |
|---|---|
| High amount | Transaction >= ₹50,000 |
| Very high amount | Transaction >= ₹100,000 |
| Country mismatch | Billing and shipping countries differ |
| Rapid purchases | 5+ transactions per customer in 2 minutes |
| Multiple devices or IPs | Unusual device/IP count within a time window |

These are illustrative thresholds. A fraud alert indicates **suspicious activity**, not confirmed fraud. Adjust this section to match the rules in the uploaded notebooks.

## 📊 Power BI Dashboard

The dashboard highlights:

- Total transactions and fraud alerts
- Fraud alert percentage and suspicious amount
- Alerts over time
- Top risky customers and fraud reasons
- Geographical trends

Add your dashboard screenshot at `dashboard/fraud-overview.png`, then uncomment:

<!-- ![Fraud Dashboard](dashboard/fraud-overview.png) -->

## 📁 Repository Structure

```text
azure-ecommerce-fraud-detection/
├── README.md
├── adf/               # Exported ADF JSON files
├── databricks/        # Bronze, Silver, Gold notebooks
├── event-producer/    # Python producer script
└── dashboard/         # Power BI screenshots / PBIX
```

## ▶️ How to Explore

1. Review the architecture diagram.
2. Open `adf/` for batch ingestion pipeline exports.
3. Open `event-producer/` for the Python transaction generator.
4. Follow notebooks in `databricks/` from Bronze to Silver to Gold.
5. View final results in `dashboard/`.

This repository showcases the implementation rather than offering one-click deployment. Running it requires your own Azure resources and credentials.

## 💡 Key Learnings

- REST API ingestion and ADF orchestration
- Event Hubs and Structured Streaming integration
- Micro-batches, checkpointing, watermarking and deduplication
- Batch dimension enrichment of streaming data
- Delta Lake medallion architecture
- Fraud KPIs and Power BI visualization

## 🔮 Future Ideas

- Add Event Hubs Capture for replay archives
- Add automated data-quality tests
- Use idempotent Delta `MERGE` writes for retry-safe `foreachBatch` processing
- Add alert notifications and more realistic risk rules

---

*Personal learning project. Transactions are synthetic; no real payment details or secrets are included.*

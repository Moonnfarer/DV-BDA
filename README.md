# EU International Trade Analytics — An End-to-End Big Data Pipeline

> End-to-end Big Data pipeline on 60M+ EU trade flows (Eurostat Comext, 2025–2026). PySpark ETL, 3 ML models (GBT, K-Means, Random Forest), and 3 interactive Power BI dashboards. Built with CRISP-DM / POST-DS methodology on Google Colab.

---

## Overview

This project implements a full **CRISP-DM / POST-DS** pipeline (Costa & Aparicio, 2020) on 14 months of EU bilateral trade data from Eurostat's Comext database, covering January 2025 to February 2026. Starting from raw monthly CSV exports, the pipeline ingests, cleans, and enriches approximately 60 million trade flow records using **PySpark on Google Colab**, applies three complementary machine learning models via PySpark MLlib, and delivers strategic insights through three interactive **Power BI dashboards** backed by 11 custom DAX measures.

---

## Pipeline Architecture

![Architecture Diagram](img/architecture_diagram.png)

```
Eurostat CSVs (14 files · ~10 GB · ~60M rows)
        │
        ▼  Phase 2 — Ingestion
PySpark parallel read (spark.read.csv, glob pattern)
        │
        ▼  Phase 3 — ETL & Cleaning
try_cast + regex · null/negative removal · PERIOD parsing
        │
        ▼  Phase 4 — Country Enrichment
ISO-2 → Country name (200+ territories · double join)
        │
        ▼  Phase 5 — Feature Engineering
10 features: log_value, log_volume, unit_price_eur_kg,
log_unit_price, quarter, is_export, Year, Month,
reporter_idx, partner_idx
        │
        ▼  Phase 6 — Machine Learning (PySpark MLlib)
GBT Regression · K-Means Clustering · Random Forest Classification
        │
        ▼  Phase 7 — Evaluation
RMSE · MAE · R² · Silhouette · F1 · AUC-ROC
        │
        ▼  Phase 8 — Anomaly Detection & Insights
3-sigma outliers · market share · trade balance
        │
        ▼  Phase 9 — Deployment
5 Parquet aggregations (Power BI) · MongoDB Atlas (3 collections)
        │
        ▼  Phase 10 — Visualisation
3 Power BI dashboards · 11 DAX measures
```

---

## Technology Stack

| Layer | Technology |
|---|---|
| Processing | Apache PySpark 3.4+ on Google Colab |
| Storage | Parquet on Google Drive (partitioned by PERIOD & FLOW) |
| NoSQL | MongoDB Atlas (model_results, country_summary, cluster_assignments) |
| Machine Learning | PySpark MLlib |
| Visualisation | Microsoft Power BI Desktop · 11 custom DAX measures |
| Methodology | CRISP-DM / POST-DS (Costa & Aparicio, 2020) |

---

## Dataset

The raw data is **not included** in this repository (~10 GB uncompressed).

**To obtain the data:**
1. Go to the [Eurostat Comext Bulk Download portal](https://ec.europa.eu/eurostat/web/international-trade-in-goods/data/bulk-download)
2. Download the 14 monthly CSV files for **January 2025 – February 2026**
3. Place them in a single Google Drive folder (e.g. `Data Eurostat/`)
4. The three reference files in `data/reference/` are already included in this repository

**Key columns in the raw data:** `REPORTER`, `PARTNER`, `PRODUCT_NC`, `FLOW`, `VALUE_EUR`, `QUANTITY_KG`, `PERIOD`

---

## Repository Structure

```
├── Eurostat_Pipeline_Complete.ipynb    # Main notebook — all 10 pipeline phases
├── data/
│   └── reference/
│       ├── CN_classification.txt           # 8-digit CN product code descriptions (~6 MB)
│       ├── PARTNERS_classification.txt     # Partner country ISO-2 mappings (~14 KB)
│       └── REPORTERS_classification.txt    # EU reporter country mappings (~1 KB)
├── powerbi/
│   └── EU_Trade_Analytics.pbix            # Power BI report (3 dashboards · 11 DAX measures)
├── report/
│   ├── EU_Trade_Analytics_Report.docx     # Technical report
│   └── EU_Trade_Analytics_Report.pdf      # Technical report (PDF)
├── presentation/
│   └── EU-International-Trade-Analytics.pptx
├── requirements.txt
└── README.md
```

---

## Setup & Environment

### Requirements

```bash
pip install -r requirements.txt
```

The pipeline runs on **Google Colab**. All heavy processing (PySpark, MLlib) is handled within the Colab runtime — no local Spark installation is needed. See `requirements.txt` for the full dependency list.

### Google Drive

All notebooks read from and write to **Google Drive**. Before running, update the `BASE_PATH` variable at the top of the notebook to point to your Drive folder containing the 14 monthly CSV files:

```python
BASE_PATH = "/content/drive/MyDrive/YOUR_FOLDER_NAME"
```

### MongoDB Atlas (optional)

The pipeline exports model results and aggregations to MongoDB Atlas. Replace the `MONGO_URI` placeholder in Phase 9 with your Atlas connection string:

```python
MONGO_URI = "mongodb+srv://<username>:<password>@cluster0.xxxxx.mongodb.net/"
```

If no URI is provided, the pipeline completes normally and skips the MongoDB export.

---

## How to Run

Open `Eurostat_Pipeline_Complete.ipynb` in Google Colab and run all cells in order. The notebook is self-contained and walks through all 10 phases sequentially.

| Phase | What it does |
|---|---|
| 1 — Infrastructure | Mounts Google Drive, installs PySpark and dependencies, initialises Spark session |
| 2 — Ingestion | Loads all 14 CSV files in parallel into a single distributed DataFrame (~60M rows) |
| 3 — ETL & Cleaning | Strips non-numeric noise, casts types via `try_cast`, removes nulls and negatives |
| 4 — Country Enrichment | Joins ISO-2 codes to full country names (200+ territories, applied twice) |
| 5 — Feature Engineering | Builds 10 predictive features including log transforms, unit price, and encoded categoricals |
| 6 — Machine Learning | Trains GBT Regressor, K-Means (k=5), and Random Forest Classifier |
| 7 — Evaluation | Computes RMSE/MAE/R² (regression), Silhouette (clustering), F1/AUC-ROC (classification) |
| 8 — Anomaly Detection | Flags flows >3σ above mean; computes market share and trade balance per country |
| 9 — Deployment | Exports 5 Parquet aggregations to Drive and 3 collections to MongoDB Atlas |
| 10 — Visualisation | Renders 5 matplotlib charts to validate pipeline output before Power BI |

All stages are **fully idempotent** — re-running any phase produces identical output.

---

## Machine Learning Models

| # | Model | Task | Features | Metrics |
|---|---|---|---|---|
| 1 | GBT Regressor | Predict log(Trade_Value_EUR) | log_volume, log_unit_price, Year, Month, quarter, is_export, reporter_idx, partner_idx | RMSE, MAE, R² |
| 2 | K-Means (k=5) | Segment partner countries into trade tiers | total_value, avg_value, std_value, avg_unit_price, export_ratio, n_transactions | Silhouette Score |
| 3 | Random Forest Classifier | Predict Import vs Export direction | log_volume, log_unit_price, Year, Month, quarter, reporter_idx, partner_idx | F1, AUC-ROC, Precision, Recall |

Baselines for Model 1: Random Forest Regressor and Linear Regression.

---

## Power BI Dashboards
> **Download:** [EU_Trade_Analytics.pbix](https://drive.google.com/file/d/1zkr-_9JyzcUfGrgyIXYG6Ls3_DkYkAdD/view?usp=share_link) *(too large for GitHub)*
> 
Open `powerbi/EU_Trade_Analytics.pbix` in **Power BI Desktop**. The report connects to the 5 Parquet aggregations exported by Phase 9.

| Dashboard | Description |
|---|---|
| Executive Overview | KPI cards, world map, top-10 partner bar chart, import/export donut |
| Country Deep-Dive | Dropdown explorer for 200+ partners with reactive KPIs, monthly evolution, and EU member state matrix |
| Strategic Insights | HHI index (470), partner treemap, 3-sigma anomaly table, country tier scatter |

---

## Key Findings

- **EU trade surplus:** Total trade 34,910 Md€ — exports exceed imports by 1,056 Md€ over the period
- **Healthy diversification:** HHI of 470, well below the 1,500 risk threshold — no single partner exceeds 15% of flows
- **Persistent China deficit:** EU imported 1,517 Md€ from China vs 539 Md€ exported — a deficit of 978 Md€ across all 14 months
- **Product complexity divide:** Pharmaceutical and machinery flows show fundamentally different unit price profiles vs bulk commodities
- **Anomalies reveal strategic flows:** Flows flagged by the 3-sigma rule correspond to energy contracts, defence procurement, and strategic commodity purchases

---

## References

Costa, C. J., & Aparicio, J. T. (2020). POST-DS: A Process to Support Data Science. *2020 15th Iberian Conference on Information Systems and Technologies (CISTI)*. IEEE.

Eurostat. (2025). *Comext Bulk Download Facility*. European Commission. https://ec.europa.eu/eurostat/web/international-trade-in-goods/data/bulk-download

---

## Authors

Big Data & Analytics — 2025/2026

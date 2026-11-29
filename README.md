# Retail Sales & Rebates Lakehouse

A PySpark and Delta Lake pipeline that reconciles retail **sales** with **rebates**
and produces a trusted net revenue view per region, using a Bronze / Silver / Gold
(medallion) architecture.

## Problem
Sales and rebate data came from separate systems and did not match. Data quality issues
(impossible amounts, negative quantities, rebates linked to bad sales, inconsistent
country and customer values) made net revenue unreliable.
This project cleans, reconciles and models the data into a star schema for analysis.

## Architecture

Raw CSV -> Bronze -> Silver -> Gold (star schema) -> Analysis

| Layer  | What it does |
|--------|--------------|
| Raw    | CSV files downloaded from cloud storage with the Azure Blob SDK |
| Bronze | Incremental, append-only load of the raw files into Delta, with metadata columns and a control table of loaded files |
| Silver | Cleaning, validation, deduplication, quarantine of bad records, and sales-rebate reconciliation |
| Gold   | Star schema: `fact_sales`, `dim_sales_rep`, `dim_customer`, `dim_product`, `dim_date`, `dim_country`, `fx_rates` |

## Key design decisions
- **Incremental Bronze with a control table:** only new files are loaded, and reruns are safe.
- **Quarantine instead of delete:** bad records go to `*_quarantine` tables with the reason, so nothing is lost.
- **Outlier rule:** IQR on log10(sale amount) to catch impossible amounts.
- **Reconciliation in Silver only:** one place where sales and rebates are joined.
- **Star schema in Gold:** simple joins and fast queries for BI tools.

## Data quality issues handled
- Impossible sale amounts (outliers)
- Negative quantities
- Rebates linked to quarantined sales
- Rebates larger than the sale (flagged, not removed)
- Inconsistent customer names and country codes

## Project structure
```
src/
  ingest.py   # download raw CSVs from Azure Blob Storage
  bronze.py   # raw -> Bronze Delta
  silver.py   # clean, quarantine, reconcile
  gold.py     # star schema
  utils.py    # Spark session helper
Final_Analysis.ipynb   # insights on the Gold tables
```

## How to run
```bash
pip install -r requirements.txt
cp .env.example .env        # add your own storage details
python src/ingest.py
python src/bronze.py
python src/silver.py
python src/gold.py
```
Then open `Final_Analysis.ipynb`.

> **Data is not included.** The source data was provided privately and is not
> published in this repo. To run the pipeline, point `.env` at your own CSV
> files with the same layout (`sales/` and `rebates/`), or use a small sample
> of your own data.

## Results (analysis notebook)
- Total sales vs total rebates and net revenue by region
- Top performing sales reps
- Data quality findings and their impact on net revenue

## Possible improvements
- Upsert (MERGE) in Silver and Gold instead of overwrite
- Dynamic FX rate table (for example from ECB daily rates) instead of one fixed rate
- Unit tests and data quality checks as code
- Orchestration (Databricks Workflows or Airflow) and CI
- Table registration in a catalog (Unity Catalog)

## Tech stack
Python, PySpark, Delta Lake, Azure Blob Storage SDK, Jupyter

## Author
Ravi Maurya, Data Engineer / Senior Data Analyst
[LinkedIn](<https://www.linkedin.com/in/ravimaurya704/>) | [Email](mailto:ravimaurya704@gmail.com)

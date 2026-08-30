# Real-Time E-Commerce Customer Insights Dashboard

An end-to-end **Medallion architecture** pipeline on Databricks that turns raw e-commerce transactions into an executive dashboard: revenue trends, top products, country performance, and RFM-based customer segmentation, showing the latest data each time it is refreshed.

![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat-square&logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8?style=flat-square)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-4479A1?style=flat-square&logo=postgresql&logoColor=white)

## Overview

Cross-selling and retention decisions are only as good as the data behind them. This project builds a full pipeline, not just a dashboard: raw transaction files land in cloud storage, get picked up incrementally by Auto Loader, flow through Bronze, Silver, and Gold Delta tables, and land in a Databricks SQL Dashboard that an executive or retention team can act on directly, including a headline metric for revenue currently at risk from customers who have gone quiet.

**A note on "real time":** the near real-time part of this system is entirely in the ingestion pipeline. Auto Loader picks up new files within its trigger interval, so the Gold tables are current shortly after new data lands. The dashboard itself is a separate layer on top: Databricks AI/BI Dashboards do not auto-refresh an open browser session, and there is no per-widget or continuous "every N minutes" refresh setting. Viewers see the latest data when they click Refresh, or when a scheduled cache refresh has run (which updates the cached results, not an already open view, and can optionally email or Slack a snapshot to subscribers on that cadence). This dashboard uses manual refresh, which is the more honest choice for a portfolio project; it does not overclaim a live view that the platform does not actually provide.

## Dataset

Online Retail II, UCI Machine Learning Repository. UK-based online retail store, 2009 to 2011, about 1,067,371 rows across 8 columns: Invoice, StockCode, Description, Quantity, InvoiceDate, Price, Customer ID, Country.

## Architecture

Six stages, each building on the last:

**1. Landing zone (Unity Catalogue Volume)**
Raw CSVs land here. The full dataset is split into 50,000-row batches to simulate real incremental arrival rather than one bulk load.

**2. Auto Loader (Structured Streaming)**
Watches the landing zone continuously. New files are picked up as they arrive without rescanning the whole directory, which is what makes this near real-time rather than a nightly batch job.

**3. Bronze table**
Raw data written exactly as read, no cleaning. This is the immutable audit trail; if a downstream cleaning rule turns out wrong, reprocessing starts here rather than needing to re-ingest from source.

**4. Silver table**
Invalid records filtered out (negative quantity or price, null customer IDs, cancelled invoices), types explicitly cast, `TotalAmount` calculated, and the customer identifier standardised to `Customer_Id`.

**5. Gold tables**
Four business-ready aggregates built from Silver: `daily_sales`, `top_products`, `country_sales`, and `rfm_segments`.

**6. Databricks SQL Dashboard**
Built directly on the Gold tables. Viewers click Refresh to pull the latest data, since Databricks AI/BI Dashboards do not auto-refresh an open session; a scheduled cache refresh with email or Slack subscription is available as a separate option if periodic snapshots to stakeholders are wanted later.

## Execution Guide

Run these in order on a cluster with Databricks Runtime ML or standard SQL access.

| File | Purpose | What to expect |
|---|---|---|
| `01_create_volume_and_landing_zone` | Creates the catalogue, schema, and volume; splits the source CSV into batches and uploads them to the landing zone | Console messages confirming the volume was created and each batch uploaded |
| `02_auto_loader_bronze` | Starts Auto Loader, streams the landing zone into `bronze_orders` | A running streaming query; `bronze_orders` populates with raw data |
| `03_bronze_to_silver` | Cleans and transforms Bronze into `silver_orders` | `TotalAmount` stored as a proper double, `Customer_Id` uniformly named |
| `04_silver_to_gold` | Builds the four Gold tables | `daily_sales`, `top_products`, `country_sales`, `rfm_segments` appear in the schema |
| `5_dashboard_queries` | The exact queries behind every dashboard widget, saved as a Query object rather than a notebook | Ready to use as datasets in the SQL Dashboard |

## Data Quality Issues Found and Fixed

Worth documenting honestly rather than presenting this as flawless on the first attempt, since catching these is the actual point of building it carefully:

- **InvoiceDate parsing silently returned null.** The declared timestamp format assumed a 4-digit year; the real landing zone data used a 2-digit year (`12/1/10 8:26`, not `12/1/2010 8:26`). Spark's CSV parser fails silently under PERMISSIVE mode rather than raising an error, so this took inspecting raw string values directly to catch. Fixed by matching the actual format (`M/d/yy H:mm`).
- **Customer counts were showing 1 for every row**, across three separate Gold tables. Root cause was `COUNT(DISTINCT 'Customer_Id')`, a quoted string literal rather than a column reference, which always evaluates to exactly one distinct value regardless of group. Fixed by removing the quotes.
- **RFM segment labels did not match their own scoring logic.** Four of the eight segment conditions had an inverted comparison operator (`>=` where `<=` was intended, and vice versa), which meant "New Customer" was catching almost anyone with decent recency regardless of how much they had actually bought, and genuinely dormant, low value customers were falling through to a meaningless "Others" bucket instead of "Hibernating". Verified by hand tracing real customer rows against the CASE statement before and after the fix.
- **"Top products" included non-product line items.** `POST` (postage) and `M` (manual entry) are administrative charges, not merchandise, and were outranking genuine top sellers. Filtered out of the Gold query.

## Key Results and Business Insights

- **Revenue tracking**: daily revenue, order counts, and average order value, trackable trend over the full 2009 to 2011 period.
- **Top performers**: best-selling products and highest-performing countries, with administrative line items excluded so the ranking reflects actual merchandise.
- **Customer segmentation**: automatic RFM-based segmentation into Champions, Loyal Customers, Potential Loyalists, New Customer, At Risk, Cannot Lose Them, Promising, and Hibernating, enabling targeted retention and marketing rather than one-size-fits-all outreach.
- **At risk revenue exposure**: a single headline number, the total monetary value tied to customers in the At Risk and Cannot Lose Them segments, put directly in front of leadership rather than buried in a customer-level table.

## Tech Stack

| Layer | Tools |
|---|---|
| Data processing | Apache Spark (PySpark), Structured Streaming |
| Storage and governance | Unity Catalog, Delta Lake, Volumes |
| Ingestion | Auto Loader (Cloud Files) |
| Analytics | Databricks SQL, SQL Warehouses |
| Visualisation | Databricks SQL Dashboard (formerly Lakeview) |

## Repository Structure

```
.
├── README.md
├── requirements.txt
├── .git/
├── data/
│   └── online_retail_II.csv              # not committed, see Reproducing below
├── notebooks/
    └── 01_create_volume_and_landing_zone
    └──02_auto_loader_bronze
    └──03_bronze_to_silver
    └── 04_silver_to_gold
├── dashboard
    └── 5_dashboard_queries                # Query object, not a notebook
    └── Real Analytics Dashboard
├── dashboard.png
```

## Reproducing This Project

1. Download Online Retail II from the UCI Machine Learning Repository.
2. Import the four notebooks and the query object into your Databricks workspace, in the numbered order above.
3. Update the `csv_path` variable in `01_create_volume_and_landing_zone` to point at your downloaded file.
4. Attach a cluster and run the five notebooks in order.
5. Build the SQL Dashboard using the queries saved in `5_dashboard_queries`. Use manual refresh, or set up a scheduled cache refresh with an email/Slack subscription under the dashboard's Schedule menu if periodic snapshots are useful, keeping in mind it will not live update an already open browser tab either way.

## Author

Md Junayed Miah
MSc Data Science, Friedrich-Alexander-Universität Erlangen-Nürnberg
[junayed.miah7667@gmail.com](mailto:junayed.miah7667@gmail.com)

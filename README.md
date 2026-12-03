# NYC Taxi Data Warehouse — Python ETL & Dimensional Modeling

An end-to-end data engineering project that ingests large-scale public NYC taxi
data from three heterogeneous sources, cleans it, models it as a star-schema
data warehouse in MySQL, and answers business questions with analytical SQL.

Built as the capstone project for **MIS/MBAN 664A — Data Management for
Analytics** (MS Business Analytics). Final grade: **A**.

---

## Project Overview

The goal was to turn a large, messy, real-world dataset into something analysts
can actually query — and to keep it current as new data is published, without
rebuilding from scratch each time.

- **Scale:** 18,880,118 trip records (Jan–May 2026), ~3.7M rows/month
- **Sources:** NYC TLC yellow-taxi trips (Parquet), taxi-zone lookup (CSV),
  NOAA Central Park weather (CSV)
- **Target:** MySQL star-schema warehouse (1 fact table + 7 dimensions)
- **Core skill:** idempotent **incremental loading** — each new month is added
  without duplicating, overwriting, or orphaning existing data

---

## Architecture

```
  Sources                 ETL (Python)              Warehouse (MySQL)
┌──────────────┐      ┌──────────────────┐       ┌─────────────────────┐
│ Taxi Parquet │──┐   │ extract.py       │       │ fact_trips          │
│ Zone CSV     │──┼──▶│ transform.py     │──────▶│ 7 dimension tables  │
│ Weather CSV  │──┘   │ load.py          │       │ load_log (control)  │
└──────────────┘      └──────────────────┘       └─────────────────────┘
                              │                            │
                       profiling &                  analytical SQL
                       cleaning rules                (business insights)
```

---

## Dimensional Model

**Grain:** one row in `fact_trips` = one completed yellow-taxi trip.

| Table | Type | Grain |
|---|---|---|
| `fact_trips` | Fact | one taxi trip |
| `dim_date` | Dimension | one calendar day (role-playing: pickup & dropoff) |
| `dim_time` | Dimension | one minute of day (role-playing: pickup & dropoff) |
| `dim_location` | Dimension | one taxi zone (role-playing: pickup & dropoff) |
| `dim_weather` | Dimension | one day (bridged to trip grain via `date_key`) |
| `dim_vendor` | Dimension | one vendor |
| `dim_rate_code` | Dimension | one rate code |
| `dim_payment_type` | Dimension | one payment type |
| `load_log` | Control | one source-month load (not a dimension) |

**Key design decisions**
- **Role-playing dimensions:** pickup and dropoff share one physical
  `dim_location` / `dim_date` / `dim_time`, referenced twice, avoiding
  redundant tables.
- **Weather grain mismatch:** daily weather is joined to trip-level facts
  through a `date_key` bridge (many trips → one day). `weather_key` is nullable
  so a missing weather day never drops a trip.
- **Deterministic surrogate keys:** keys are assigned in pandas
  (e.g. `date_key = YYYYMMDD`), not via `AUTO_INCREMENT`, so the key for a given
  natural value is identical across every monthly load — making incremental
  loads reproducible.

---

## Incremental Load & Idempotency

The pipeline runs the same code for the first load and every load after.

- A **`load_log` control table** records which source-months are already loaded.
  The pipeline checks it and skips months already marked `success`.
- **Dimensions** load with `INSERT IGNORE` on unique natural keys — existing
  members are skipped, new ones absorbed automatically.
- **Facts** use **delete-then-insert per month**
  (`DELETE WHERE source_month = ?` before insert), so re-running a month never
  inflates counts.
- A **reconciliation report** proves raw → cleaned → loaded counts tie out, and
  that the warehouse total equals the sum of each monthly load
  (**MATCH: True**, 18,880,118 rows, 98.9%+ retention).

---

## Data Quality Highlights

From profiling January 2026 (3,724,889 raw rows), retaining 98.9%:

- Excluded provably invalid rows (negative fares, >150-mile trips,
  dropoff-before-pickup, multi-day durations, out-of-month timestamps).
- Converted meaningless `passenger_count = 0` to `NULL` (kept the row's valid
  fare/distance).
- Retained a **systemic 29% NULL block** (`RatecodeID`, `store_and_fwd_flag`,
  etc.) by filling sentinels instead of deleting a third of the month.
- Cross-checked Feb–May: retention stayed 98.9–99.6%, confirming the rules
  generalize rather than overfit January.

---

## Analytical Questions Answered

Using the completed warehouse (see [`sql/analytical_queries.sql`](sql/analytical_queries.sql)):

1. Which boroughs generate the most revenue per trip, and how does it shift by
   time of day?
2. Is there a measurable relationship between weather and trip volume / fares?
3. How does tipping behavior vary by payment type and borough?
4. How do trip volume and average fare trend month over month?
5. Which borough-to-borough corridors carry the most volume and value?

Each query is paired with a written business interpretation in
[`docs/analytical_queries_insights.xlsx`](docs/).

---

## Repository Structure

```
nyc-taxi-data-warehouse/
├── etl/
│   ├── extract.py        # parameterized extraction (year/month), schema validation
│   ├── transform.py      # cleaning, dimension building, surrogate keys, weather integration
│   └── load.py           # MySQL load, idempotent incremental logic, reconciliation
├── sql/
│   ├── nyc_taxi_schema.sql      # star-schema DDL
│   └── analytical_queries.sql   # 5 business queries
├── notebooks/
│   ├── profile_january.ipynb    # data profiling
│   └── etl_execution.html       # end-to-end run record
├── docs/
│   ├── design_justification_memo
│   ├── dimensional_model_design
│   ├── data_profiling_report
│   ├── incremental_load_reconciliation
│   ├── ai_usage_reflection
│   └── analytical_queries_insights.xlsx
├── diagrams/
│   └── star_schema_erd.png
└── README.md
```

---

## Tech Stack

**Python** (pandas, SQLAlchemy, mysql-connector) · **MySQL** · **SQL** ·
**Jupyter** · dimensional modeling · ETL · incremental loading

---

## How to Run

```bash
# 1. Install dependencies
pip install pandas pyarrow sqlalchemy mysql-connector-python

# 2. Create the schema (MySQL)
mysql -u root -p < sql/nyc_taxi_schema.sql

# 3. Set your MySQL password in load.py (replace YOUR_PASSWORD)

# 4. Run the pipeline for a month (initial load)
#    then incremental loads for later months
python etl/load.py        # orchestrates extract -> transform -> load
```

> Data sources are public: NYC TLC trip records, taxi-zone lookup, and NOAA
> Central Park daily weather.

---

## Author

**Yanting Liao** — MS Business Analytics
University of Dayton · 2025–2026

*This project was completed with AI used as a coding assistant; all design,
grain, cleaning, and modeling decisions are my own. See
[`docs/ai_usage_reflection`](docs/) for details.*

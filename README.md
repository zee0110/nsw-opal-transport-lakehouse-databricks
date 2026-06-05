# NSW Opal Transport Lakehouse — Azure Databricks + Spark (Delta Lake)

**A medallion-architecture (bronze → silver → gold) data-engineering pipeline for NSW Opal public-transport tap data, built with PySpark and Delta Lake for Azure Databricks. It ingests raw tap events, sessionises them into journeys, and produces patronage and journey marts for BI — orchestrated by Azure Data Factory / Databricks Jobs.**

> Built to demonstrate cloud data engineering: scalable ETL/ELT in Spark, a
> Delta Lake medallion lakehouse, data modelling and warehousing, sessionisation
> with window functions, idempotent loads (Delta MERGE / Auto Loader), and Azure
> orchestration — on a Transport-for-NSW-style dataset.

---

## What it does

Raw Opal card taps arrive as an unordered event feed (tap-on / tap-off), with
real-world messiness: duplicate taps, unmatched taps and missing fares. The
pipeline turns that into trusted, analytics-ready data:

| Layer | Purpose | Key engineering |
|---|---|---|
| **Bronze** | Land raw taps + station reference as Delta | schema-on-read, ingest metadata, **Auto Loader** incremental files |
| **Silver** | Clean, type, deduplicate, and **sessionise** taps into journeys | window functions to pair tap-on→tap-off per card; flag incomplete journeys; **Delta MERGE** upsert (idempotent) |
| **Gold** | Patronage & journey marts for BI | daily patronage by mode, station boardings, journey stats, peak vs off-peak, top OD pairs; partition + Z-ORDER |

## Proven results (runs on ~258,000 tap events)

Running the pipeline end to end produces:

- **131,935 journeys** sessionised from raw taps; **94.5% matched** to a tap-off,
  **7,272 incomplete journeys correctly flagged** (not silently dropped).
- **Train** dominates (≈75k journeys); **68% of journeys occur in peak** hours.
- Busiest boarding points: **Central, Town Hall, Parramatta, Wynyard, Chatswood**.
- Revenue, average journey duration and fare computed per mode.

Charts and a summary table are in [`outputs/`](outputs/).

## Architecture

```
 Raw (ADLS)         Bronze (Delta)        Silver (Delta)            Gold (Delta)
 ──────────         ──────────────        ───────────────           ────────────
 opal_taps.csv ──►  bronze_opal_taps ──►  silver_journeys      ──►   gold_daily_patronage_by_mode
 stations.csv  ──►  bronze_stations       (clean + sessionise        gold_station_patronage
                                           + MERGE upsert)            gold_journey_stats_by_mode
                                                                      gold_peak_vs_offpeak
                                                                      gold_top_od_pairs
        Orchestration: Azure Data Factory  ─►  Databricks Jobs (bronze ─► silver ─► gold)
```

## Tech stack

**Azure Databricks** · **PySpark** (DataFrame API, window functions, joins,
aggregations) · **Delta Lake** (ACID tables, MERGE upserts, Auto Loader, OPTIMIZE
/ Z-ORDER) · **Azure Data Factory** (orchestration) · **ADLS Gen2** (storage) ·
dimensional **data modelling / warehousing** · Python · Parquet.

## Run it

### On Azure Databricks (production target — writes Delta)
1. Import the `notebooks/` into a Databricks Repo.
2. Point storage at ADLS Gen2 (widgets `lake_root`, `raw_root`).
3. Create the job from [`conf/databricks_job.json`](conf/databricks_job.json)
   (bronze → silver → gold), and optionally trigger it from the ADF pipeline in
   [`conf/adf_pipeline_opal_ingest.json`](conf/adf_pipeline_opal_ingest.json).

### Locally (no cloud account — Spark + Parquet)
The same transformation logic runs locally via `src/pipeline.py`, writing Parquet
instead of Delta so it reproduces with no Azure setup:
```bash
pip install -r requirements.txt
python scripts/generate_raw_data.py    # build the raw tap dataset
python src/pipeline.py                 # bronze -> silver -> gold  (WRITE_FORMAT=parquet)
python src/analysis.py                 # summary CSV + charts in outputs/
```
> On Databricks set `WRITE_FORMAT=delta`; the runtime ships Delta Lake, so the
> identical code writes Delta tables. Delta is not bundled outside Databricks,
> which is why the local run uses Parquet — the engineering logic is identical.

## Repository structure

```
nsw-opal-transport-lakehouse-databricks/
├── README.md
├── requirements.txt
├── scripts/generate_raw_data.py     # builds the raw Opal tap dataset
├── src/
│   ├── pipeline.py                  # runnable Spark medallion pipeline (local)
│   └── analysis.py                  # gold -> summary CSV + charts
├── notebooks/                       # Databricks (Delta) versions
│   ├── 01_bronze_ingest.py          # Auto Loader + Delta
│   ├── 02_silver_transform.py       # sessionise + Delta MERGE upsert
│   └── 03_gold_aggregate.py         # Gold marts + Z-ORDER
├── conf/
│   ├── databricks_job.json          # Databricks Jobs (task dependencies)
│   └── adf_pipeline_opal_ingest.json# Azure Data Factory pipeline
├── data/raw/                        # generated raw inputs
└── outputs/                         # summary CSV + charts
```
*(`data/lake/` — the generated bronze/silver/gold tables — is a build artifact and
is git-ignored, like any warehouse output.)*

## Using real data instead

Swap the raw inputs for **Transport for NSW Open Data** (Opal Trips / patronage,
GTFS stops) — same columns, same pipeline.

## Skills demonstrated

Cloud data engineering · scalable ETL/ELT in **Spark** · **Delta Lake** medallion
lakehouse · data modelling & warehousing · window-function sessionisation ·
idempotent loads (MERGE, Auto Loader) · **Azure Databricks / Data Factory**
orchestration · performance (partitioning, Z-ORDER) · data governance & quality.

## Data note

**All data is simulated and illustrative**, produced by
`scripts/generate_raw_data.py` with a fixed seed. Station names, modes and lines
are anchored to the real Sydney network so the data is realistic; cards, taps,
times and fares are synthetic. Structure mirrors Transport for NSW Open Data
(Opal Trips / Patronage). **Nothing here is official data.**

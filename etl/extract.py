"""
extract.py
------------------------------------------------------------------
Project 2 | NYC Taxi Data Warehouse — EXTRACT stage.

The first stage of the pipeline. Its ONLY job is to *acquire* the three raw
source feeds for a target month and hand back clean, validated DataFrames to
transform.py. It does NOT clean, model, or load — that separation keeps each
stage independently testable.

THE FOUR JOBS (map onto Deliverable 4: extract.py)
  1. build_taxi_url()     — turn (year, month) into the canonical TLC URL
  2. extract_taxi()       — download/read one month of trip records (Parquet),
                            reusing a local copy if present
  3. extract_zone()       — read the static taxi-zone lookup (CSV)
  4. extract_weather()    — read the NOAA daily weather file (CSV)
  + extract_month()       — orchestrator: returns all three, after validation

KEY DESIGN DECISIONS (quote into the Design Justification Memo)
  * PARAMETERISED BY (year, month), never a hard-coded filename. The TLC file
    name is perfectly predictable (yellow_tripdata_YYYY-MM.parquet), so the
    extractor CONSTRUCTS the URL. Loading a newly published month costs one
    argument change, not a code edit.
  * GRACEFUL FAILURE: a month TLC has not published yet, or a corrupt file,
    must NOT crash the pipeline. Missing/မalformed sources raise a clear,
    typed error (FileNotFoundError / ExtractionError) that the orchestrator
    can catch and log as status='failed' — the warehouse is never left half
    written because extract refused to hand over bad data.
  * SCHEMA-AWARE VALIDATION: extract checks that the REQUIRED columns exist and
    WARNS (does not crash) on unexpected NEW columns. This is the first line of
    defence for the "TLC changed the schema mid-project" scenario (e.g. the
    2025 addition of cbd_congestion_fee): new columns are surfaced, not
    silently ignored, and missing critical columns fail loudly BEFORE any load.
  * LOCAL CACHE REUSE: if the Parquet file is already on disk, we read it
    instead of re-downloading ~50MB every run — faster iteration, fewer network
    round-trips, identical result.

REQUIREMENTS
    pip install pandas pyarrow requests
"""

import os
import pandas as pd

# The canonical TLC direct-download host (documented on the TLC data page).
TLC_BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data"

# Columns the downstream transform ABSOLUTELY needs. If any is missing we fail
# loudly in extract, before a single row reaches the warehouse.
REQUIRED_TAXI_COLS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "total_amount",
]

# Columns we KNOW about as of 2025+ (incl. the added cbd_congestion_fee). Any
# column outside this set is surfaced as an informational warning, not an error.
KNOWN_TAXI_COLS = set(REQUIRED_TAXI_COLS) | {
    "extra", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
    "congestion_surcharge", "airport_fee", "cbd_congestion_fee",
    "Airport_fee",  # TLC has shipped both casings across releases
}


class ExtractionError(Exception):
    """Raised when a source cannot be acquired or fails validation."""


# ==================================================================
# 1. URL BUILDER
# ==================================================================
def build_taxi_url(year, month):
    """
    Construct the canonical TLC Parquet URL for a given year+month.
    e.g. (2026, 1) -> .../trip-data/yellow_tripdata_2026-01.parquet
    This is the whole point of a predictable file-naming scheme: the pipeline
    derives the address instead of needing a human to paste a link.
    """
    return f"{TLC_BASE}/yellow_tripdata_{year:04d}-{month:02d}.parquet"


# ==================================================================
# 2. TAXI EXTRACT  (download or reuse local, then validate)
# ==================================================================
def extract_taxi(year, month, data_dir=".", force_download=False):
    """
    Acquire one month of Yellow Taxi trip records as a DataFrame.

    Strategy:
      - If a local copy exists (and force_download is False) -> read it.
      - Otherwise read straight from the TLC URL (pandas+pyarrow stream it).
    Raises ExtractionError on a missing/unpublished month or a malformed file.
    """
    source_month = f"{year:04d}-{month:02d}"
    local_path = os.path.join(data_dir, f"yellow_tripdata_{source_month}.parquet")
    url = build_taxi_url(year, month)

    try:
        if os.path.exists(local_path) and not force_download:
            print(f"  [taxi] reading local cache: {local_path}")
            df = pd.read_parquet(local_path)
        else:
            print(f"  [taxi] downloading: {url}")
            df = pd.read_parquet(url)   # pyarrow reads remote Parquet directly
    except FileNotFoundError:
        raise ExtractionError(
            f"Taxi file not found for {source_month}. TLC may not have "
            f"published this month yet: {url}")
    except Exception as e:
        # e.g. HTTP 403/404 for an unpublished month, or a truncated download
        raise ExtractionError(
            f"Failed to read taxi data for {source_month} ({url}). "
            f"Underlying error: {type(e).__name__}: {e}")

    _validate_taxi(df, source_month)
    print(f"  [taxi] OK — {len(df):,} rows, {df.shape[1]} columns")
    return df


def _validate_taxi(df, source_month):
    """
    Initial validation for a taxi extract:
      - non-empty
      - all REQUIRED columns present  (fail loudly if not)
      - report any NEW/unexpected columns (warn, do not fail) -> schema drift
    """
    if df is None or len(df) == 0:
        raise ExtractionError(f"Taxi extract for {source_month} is empty.")

    missing = [c for c in REQUIRED_TAXI_COLS if c not in df.columns]
    if missing:
        raise ExtractionError(
            f"Taxi extract for {source_month} is missing REQUIRED columns: "
            f"{missing}. Refusing to proceed — the schema may have changed.")

    unexpected = [c for c in df.columns if c not in KNOWN_TAXI_COLS]
    if unexpected:
        # Not fatal: a new column (like cbd_congestion_fee was in 2025) should
        # be noticed by a human, not silently dropped or blindly loaded.
        print(f"  [taxi] WARNING — unexpected new column(s) for {source_month}: "
              f"{unexpected}. Review before relying on them.")


# ==================================================================
# 3. ZONE EXTRACT  (static reference — read + validate)
# ==================================================================
def extract_zone(data_dir=".", filename="taxi_zone_lookup.csv"):
    """
    Read the static taxi-zone lookup (LocationID -> Borough/Zone/service_zone).
    This is near-static reference data; we read it locally every run so a newly
    published month can still resolve any LocationID already in the file.
    """
    path = os.path.join(data_dir, filename)
    if not os.path.exists(path):
        raise ExtractionError(f"Zone lookup not found: {path}")
    zones = pd.read_csv(path)

    required = {"LocationID", "Borough", "Zone", "service_zone"}
    missing = required - set(zones.columns)
    if missing:
        raise ExtractionError(f"Zone lookup missing columns: {missing}")

    print(f"  [zone] OK — {len(zones):,} zones")
    return zones


# ==================================================================
# 4. WEATHER EXTRACT  (NOAA daily — read + validate)
# ==================================================================
def extract_weather(data_dir=".", filename="weather_central_park.csv"):
    """
    Read the NOAA Central Park daily weather file. Grows in step with the trip
    data (one row per day). We only validate presence + the columns transform
    relies on; the day/grain mapping happens later in transform.
    """
    path = os.path.join(data_dir, filename)
    if not os.path.exists(path):
        # Weather is enriching, not mandatory: warn and return None so the
        # pipeline can still load trips (weather_key will be NULL downstream).
        print(f"  [weather] WARNING — weather file not found: {path}. "
              f"Trips will load with weather_key = NULL.")
        return None

    wx = pd.read_csv(path)
    if "DATE" not in wx.columns:
        raise ExtractionError(
            f"Weather file {path} has no DATE column; cannot map to days.")
    print(f"  [weather] OK — {len(wx):,} daily records")
    return wx


# ==================================================================
# ORCHESTRATOR — acquire all three sources for one month
# ==================================================================
def extract_month(year, month, data_dir=".",
                  zone_file="taxi_zone_lookup.csv",
                  weather_file="weather_central_park.csv",
                  force_download=False):
    """
    Acquire and validate all three sources for one target month.
    Returns a dict the transform stage consumes:
        {"taxi": df, "zones": df, "weather": df|None, "source_month": "YYYY-MM"}
    Raises ExtractionError if a MANDATORY source (taxi or zones) cannot be got.
    """
    source_month = f"{year:04d}-{month:02d}"
    print(f"EXTRACT — {source_month}")
    taxi = extract_taxi(year, month, data_dir, force_download)
    zones = extract_zone(data_dir, zone_file)
    weather = extract_weather(data_dir, weather_file)
    print(f"EXTRACT done — {source_month}\n")
    return {"taxi": taxi, "zones": zones, "weather": weather,
            "source_month": source_month}


# ==================================================================
# USAGE (in Jupyter)
# ==================================================================
if __name__ == "__main__":
    # Acquire January 2026. A missing/unpublished month raises ExtractionError
    # instead of crashing mid-pipeline.
    try:
        sources = extract_month(2026, 1, data_dir=".")
        print("Taxi shape :", sources["taxi"].shape)
        print("Zones shape:", sources["zones"].shape)
        print("Weather    :", None if sources["weather"] is None
              else sources["weather"].shape)
    except ExtractionError as e:
        print(f"EXTRACTION FAILED: {e}")

"""
transform.py
------------------------------------------------------------------
Project 2 | NYC Taxi Data Warehouse — TRANSFORM stage.

This module turns one month of RAW yellow-taxi records + the static zone
lookup + the monthly NOAA weather file into a set of DataFrames that map
1:1 onto the star schema (fact_trips + 7 dimensions), ready for load.py.

It does FOUR things (the four jobs the assignment requires of transform):
  1. clean_taxi_data()     — apply documented cleaning rules (evidence-based)
  2. build_dim_*()         — build every dimension table with surrogate keys
  3. build_fact_trips()    — map natural keys -> surrogate keys, add source_month
  4. weather integration   — derive date_key, map each trip to its day's weather

KEY DESIGN DECISIONS (quote these into the Design Justification Memo)
  * Surrogate keys are assigned DETERMINISTICALLY in pandas, not by relying on
    MySQL AUTO_INCREMENT. Reason: incremental loads must be reproducible — the
    location_key for zone 132 in February MUST equal the one used in January.
    Deterministic keys guarantee that without a DB round-trip.
  * Static dimensions (date, time, location, vendor, rate_code, payment_type)
    are built fully up-front from stable reference data, so every monthly run
    produces the identical dimension rows -> INSERT IGNORE makes loads idempotent.
  * dim_date / dim_time use their natural values AS the key (YYYYMMDD / HHMM):
    these are meaningful, stable, and need no auto-increment.
  * dim_weather grows one row per day; weather_key = date_key (YYYYMMDD) so it is
    also deterministic and idempotent across months.
  * Unknown fallback rows (key = -1) exist for location/vendor/rate/payment so a
    NOT NULL foreign key never fails on an unexpected id — the trip is kept, not
    dropped, and its bad id is flagged as "Unknown".
  * source_month (e.g. '2026-01') is stamped on every fact row (degenerate
    dimension) to support idempotent per-month DELETE and per-month reconciliation.
"""

import pandas as pd
import numpy as np

# ==================================================================
# STATIC REFERENCE MAPPINGS (from the TLC Yellow Taxi data dictionary)
# Kept in code because they are tiny, stable, and fully known up-front.
# Each includes an "Unknown" (-1) fallback row so no id is ever unmapped.
# ==================================================================
VENDOR_MAP = {
    1: "Creative Mobile Technologies, LLC",
    2: "Curb Mobility, LLC",
    6: "Myle Technologies Inc",
    7: "Helix",
    -1: "Unknown",
}

RATE_CODE_MAP = {
    1: "Standard rate",
    2: "JFK",
    3: "Newark",
    4: "Nassau or Westchester",
    5: "Negotiated fare",
    6: "Group ride",
    99: "Unknown (systemic NULL)",
    -1: "Unknown",
}

PAYMENT_TYPE_MAP = {
    0: "Flex Fare trip",
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
    -1: "Unknown",
}


# ==================================================================
# 1. CLEANING  (your rules, with 3 fixes applied — see comments)
# ==================================================================
def clean_taxi_data(df, month=1, year=2026):
    """
    Clean NYC Yellow Taxi trip data. Returns (cleaned_df, log_dict).
    Every rule carries a business reason for the Data Profiling Report.
    """
    original_count = len(df)
    log = {'original': original_count, 'dropped': {}, 'modified': {}}

    # Step 0: ensure datetimes are parsed
    df['tpep_pickup_datetime'] = pd.to_datetime(df['tpep_pickup_datetime'])
    df['tpep_dropoff_datetime'] = pd.to_datetime(df['tpep_dropoff_datetime'])

    # Step 1: remove negative fare_amount AND negative total_amount.
    # FIX: original comment claimed total_amount was filtered but code did not.
    # NOTE: rows where fare/total are NaN are ALSO dropped here (NaN >= 0 is
    # False). Documented in the Memo so reconciliation counts line up.
    before = len(df)
    df = df[(df['fare_amount'] >= 0) & (df['total_amount'] >= 0)]
    log['dropped']['negative_fare_or_total'] = before - len(df)

    # Step 2: remove extreme trip_distance (> 150 miles)
    before = len(df)
    df = df[df['trip_distance'] <= 150]
    log['dropped']['extreme_distance'] = before - len(df)

    # Step 3: remove impossible timestamps (dropoff > 5 min before pickup).
    # Small negatives (< 5 min) retained as clock-sync artifacts.
    before = len(df)
    time_diff = df['tpep_dropoff_datetime'] - df['tpep_pickup_datetime']
    df = df[time_diff >= pd.Timedelta(minutes=-5)]
    log['dropped']['invalid_timestamp'] = before - len(df)

    # Step 3b: NEW — remove multi-day / extreme durations (> 24h).
    # Assignment profiling explicitly names "durations of several days".
    before = len(df)
    time_diff = df['tpep_dropoff_datetime'] - df['tpep_pickup_datetime']
    df = df[time_diff <= pd.Timedelta(hours=24)]
    log['dropped']['extreme_duration'] = before - len(df)

    # Step 4: remove records whose pickup falls outside the target month
    before = len(df)
    df = df[
        (df['tpep_pickup_datetime'].dt.month == month) &
        (df['tpep_pickup_datetime'].dt.year == year)
    ]
    log['dropped']['wrong_month'] = before - len(df)

    # Step 5: passenger_count == 0 -> NULL (keep the row; AVG skips NULL)
    zero_pax = int((df['passenger_count'] == 0).sum())
    df['passenger_count'] = df['passenger_count'].replace(0, np.nan)
    log['modified']['passenger_count_zeroed'] = zero_pax

    # Step 6: fill systemic categorical NULLs with sentinels
    #   RatecodeID -> 99 (Unknown), store_and_fwd_flag -> 'N'
    ratecode_nulls = int(df['RatecodeID'].isnull().sum())
    flag_nulls = int(df['store_and_fwd_flag'].isnull().sum())
    df['RatecodeID'] = df['RatecodeID'].fillna(99)
    df['store_and_fwd_flag'] = df['store_and_fwd_flag'].fillna('N')
    log['modified']['RatecodeID_filled'] = ratecode_nulls
    log['modified']['store_fwd_flag_filled'] = flag_nulls

    # Step 7: reconciliation numbers
    final_count = len(df)
    log['final'] = final_count
    log['total_dropped'] = original_count - final_count
    log['retention_rate'] = round(final_count / original_count * 100, 2)

    _print_clean_report(log, year, month)
    return df, log


def _print_clean_report(log, year, month):
    oc = log['original']
    print("=" * 55)
    print(f"  Data Cleaning Report — {year}-{month:02d}")
    print("=" * 55)
    print(f"  Original records:      {oc:>10,}\n")
    print("  Records DROPPED:")
    for reason, count in log['dropped'].items():
        print(f"    {reason:<28} {count:>8,}  ({count/oc*100:.1f}%)")
    print(f"  {'Total dropped':<28} {log['total_dropped']:>8,}  "
          f"({log['total_dropped']/oc*100:.1f}%)\n")
    print("  Records MODIFIED (not dropped):")
    for reason, count in log['modified'].items():
        print(f"    {reason:<28} {count:>8,}")
    print(f"\n  Final records:         {log['final']:>10,}")
    print(f"  Retention rate:        {log['retention_rate']:>9.1f}%")
    print("=" * 55)


# ==================================================================
# 2. DIMENSION BUILDERS
# ==================================================================
def build_dim_date(start="2025-12-01", end="2027-01-31"):
    """
    Full-year 2026 date dimension (+ buffer days for month-boundary dropoffs).
    date_key = YYYYMMDD integer (natural, stable key — no auto-increment).
    """
    rng = pd.date_range(start=start, end=end, freq="D")
    d = pd.DataFrame({"full_date": rng})
    d["date_key"] = d["full_date"].dt.strftime("%Y%m%d").astype(int)
    d["year"] = d["full_date"].dt.year
    d["month"] = d["full_date"].dt.month
    d["month_name"] = d["full_date"].dt.month_name()
    d["day"] = d["full_date"].dt.day
    d["day_of_week"] = d["full_date"].dt.dayofweek          # 0 = Monday
    d["day_name"] = d["full_date"].dt.day_name()
    d["is_weekend"] = d["day_of_week"].isin([5, 6]).astype(int)
    d["week_of_year"] = d["full_date"].dt.isocalendar().week.astype(int)
    d["quarter"] = d["full_date"].dt.quarter
    d["full_date"] = d["full_date"].dt.date
    return d[["date_key", "full_date", "year", "month", "month_name", "day",
              "day_of_week", "day_name", "is_weekend", "week_of_year", "quarter"]]


def build_dim_time():
    """
    One row per minute of the day (1440 rows).
    time_key = hour*100 + minute (natural, stable key).
    """
    rows = []
    for h in range(24):
        for m in range(60):
            if 5 <= h <= 11:
                tod = "Morning"
            elif 12 <= h <= 16:
                tod = "Afternoon"
            elif 17 <= h <= 20:
                tod = "Evening"
            else:
                tod = "Night"
            is_peak = int((7 <= h <= 9) or (16 <= h <= 19))
            rows.append((h * 100 + m, h, m, tod, is_peak))
    return pd.DataFrame(rows, columns=["time_key", "hour", "minute",
                                       "time_of_day", "is_peak_hour"])


def build_dim_location(zone_csv):
    """
    Location dimension from the static taxi_zone_lookup.csv, plus one
    Unknown fallback row (location_key = -1) for ids not in the lookup.
    location_key assigned deterministically from LocationID.
    """
    z = pd.read_csv(zone_csv)
    z = z.rename(columns={"LocationID": "location_id", "Borough": "borough",
                          "Zone": "zone", "service_zone": "service_zone"})
    z = z[["location_id", "borough", "zone", "service_zone"]].copy()
    z["location_key"] = z["location_id"].astype(int)   # ids are unique 1..265
    unknown = pd.DataFrame([{
        "location_key": -1, "location_id": -1, "borough": "Unknown",
        "zone": "Unknown", "service_zone": "Unknown"}])
    out = pd.concat([unknown, z], ignore_index=True)
    return out[["location_key", "location_id", "borough", "zone", "service_zone"]]


def _dim_from_map(mapping, key_col, id_col, desc_col):
    """Helper: turn a {id: description} dict into a dimension DataFrame."""
    rows = [(i, i, desc) for i, desc in mapping.items()]
    df = pd.DataFrame(rows, columns=[key_col, id_col, desc_col])
    return df


def build_dim_vendor():
    return _dim_from_map(VENDOR_MAP, "vendor_key", "vendor_id", "vendor_name")


def build_dim_rate_code():
    return _dim_from_map(RATE_CODE_MAP, "rate_code_key", "rate_code_id",
                         "rate_code_desc")


def build_dim_payment_type():
    return _dim_from_map(PAYMENT_TYPE_MAP, "payment_type_key",
                         "payment_type_id", "payment_desc")


def build_dim_weather(weather_csv):
    """
    Daily weather dimension from the NOAA Central Park export.
    Grain = one row per day. weather_key = date_key = YYYYMMDD (deterministic).
    temp_avg derived as (temp_max + temp_min)/2 when NOAA omits TAVG.
    weather_condition derived from the numeric fields.
    """
    w = pd.read_csv(weather_csv)

    # NOAA columns: STATION, NAME, DATE, PRCP, SNOW, SNWD, TAVG, TMAX, TMIN
    w["weather_date"] = pd.to_datetime(w["DATE"], errors="coerce")
    w["date_key"] = w["weather_date"].dt.strftime("%Y%m%d").astype(int)
    w["weather_key"] = w["date_key"]
    w["station"] = w.get("STATION")
    w["temp_max"] = pd.to_numeric(w.get("TMAX"), errors="coerce")
    w["temp_min"] = pd.to_numeric(w.get("TMIN"), errors="coerce")
    tavg = pd.to_numeric(w.get("TAVG"), errors="coerce")
    w["temp_avg"] = tavg.fillna((w["temp_max"] + w["temp_min"]) / 2)
    w["precipitation"] = pd.to_numeric(w.get("PRCP"), errors="coerce")
    w["snow"] = pd.to_numeric(w.get("SNOW"), errors="coerce")
    w["snow_depth"] = pd.to_numeric(w.get("SNWD"), errors="coerce")
    w["wind_speed"] = np.nan   # AWND not included in this export

    def condition(r):
        if pd.notna(r["snow"]) and r["snow"] > 0:
            return "Snow"
        if pd.notna(r["precipitation"]) and r["precipitation"] > 0:
            return "Rain"
        return "Clear"
    w["weather_condition"] = w.apply(condition, axis=1)

    w["weather_date"] = w["weather_date"].dt.date
    return w[["weather_key", "weather_date", "station", "temp_max", "temp_min",
              "temp_avg", "precipitation", "weather_condition", "wind_speed",
              "snow", "snow_depth", "date_key"]]


# ==================================================================
# 3. FACT BUILDER  (natural keys -> surrogate keys, + weather + source_month)
# ==================================================================
def build_fact_trips(df, dim_location, dim_weather, source_month):
    """
    Map cleaned trip records onto fact_trips surrogate keys.
    Unknown ids fall back to key -1 so NOT NULL FKs never fail.
    weather_key may be NULL (missing weather never drops a trip).
    """
    f = pd.DataFrame(index=df.index)

    # --- measures (raw column names vary in case; handle Airport_fee etc.) ---
    def col(name, default=np.nan):
        for c in df.columns:
            if c.lower() == name.lower():
                return df[c]
        return pd.Series(default, index=df.index)

    f["fare_amount"] = col("fare_amount")
    f["tip_amount"] = col("tip_amount")
    f["total_amount"] = col("total_amount")
    f["trip_distance"] = col("trip_distance")
    f["passenger_count"] = col("passenger_count")
    f["extra"] = col("extra")
    f["mta_tax"] = col("mta_tax")
    f["tolls_amount"] = col("tolls_amount")
    f["improvement_surcharge"] = col("improvement_surcharge")
    f["congestion_surcharge"] = col("congestion_surcharge")
    f["airport_fee"] = col("Airport_fee")
    f["cbd_congestion_fee"] = col("cbd_congestion_fee")
    f["store_and_fwd_flag"] = col("store_and_fwd_flag")

    # --- surrogate FKs via deterministic maps ---
    loc_map = dict(zip(dim_location["location_id"], dim_location["location_key"]))

    def map_with_unknown(series, mapping):
        return series.map(mapping).fillna(-1).astype(int)

    f["vendor_key"] = map_with_unknown(col("VendorID"),
                                       {k: k for k in VENDOR_MAP})
    f["rate_code_key"] = map_with_unknown(col("RatecodeID"),
                                          {k: k for k in RATE_CODE_MAP})
    f["payment_type_key"] = map_with_unknown(col("payment_type"),
                                             {k: k for k in PAYMENT_TYPE_MAP})
    f["pickup_location_key"] = map_with_unknown(col("PULocationID"), loc_map)
    f["dropoff_location_key"] = map_with_unknown(col("DOLocationID"), loc_map)

    # --- date & time keys derived from timestamps ---
    pu = pd.to_datetime(col("tpep_pickup_datetime"))
    do = pd.to_datetime(col("tpep_dropoff_datetime"))
    f["pickup_date_key"] = (pu.dt.year * 10000 + pu.dt.month * 100 + pu.dt.day).astype(int)
    f["dropoff_date_key"] = (do.dt.year * 10000 + do.dt.month * 100 + do.dt.day).astype(int)
    f["pickup_time_key"] = (pu.dt.hour * 100 + pu.dt.minute).astype(int)
    f["dropoff_time_key"] = (do.dt.hour * 100 + do.dt.minute).astype(int)

    # --- weather integration: many trips -> one weather day (by pickup date) ---
    weather_days = set(dim_weather["date_key"].tolist())
    f["weather_key"] = f["pickup_date_key"].where(
        f["pickup_date_key"].isin(weather_days), other=np.nan)

    # --- degenerate dimension ---
    f["source_month"] = source_month

    return f.reset_index(drop=True)


# ==================================================================
# 4. ORCHESTRATOR
# ==================================================================
def transform_month(df_raw, year, month, zone_csv, weather_csv):
    """
    Full transform for one month. Returns a dict of DataFrames ready for load
    plus the cleaning log.

    Usage in a notebook:
        import pandas as pd, transform as T
        raw = pd.read_parquet("yellow_tripdata_2026-01.parquet")
        result = T.transform_month(raw, 2026, 1,
                                   "taxi_zone_lookup.csv",
                                   "weather_central_park.csv")
        fact = result["fact_trips"]
    """
    source_month = f"{year:04d}-{month:02d}"

    df_clean, log = clean_taxi_data(df_raw, month=month, year=year)

    dims = {
        "dim_date": build_dim_date(),
        "dim_time": build_dim_time(),
        "dim_location": build_dim_location(zone_csv),
        "dim_vendor": build_dim_vendor(),
        "dim_rate_code": build_dim_rate_code(),
        "dim_payment_type": build_dim_payment_type(),
        "dim_weather": build_dim_weather(weather_csv),
    }

    fact = build_fact_trips(df_clean, dims["dim_location"],
                            dims["dim_weather"], source_month)

    log["loaded_candidate"] = len(fact)
    result = {"fact_trips": fact, "log": log, "source_month": source_month}
    result.update(dims)
    return result

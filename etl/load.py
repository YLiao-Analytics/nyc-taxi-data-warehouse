"""
load.py
------------------------------------------------------------------
Project 2 | NYC Taxi Data Warehouse — LOAD stage.

Takes the DataFrames produced by transform.transform_month() and writes them
into the MySQL star schema, with an IDEMPOTENT, INCREMENTAL-aware strategy.

THE FIVE JOBS (map onto Deliverables 4 & 5)
  1. connect()            — build a reusable SQLAlchemy engine to MySQL
  2. already_loaded()     — ask load_log whether this month is already in
  3. load_dimensions()    — INSERT IGNORE every dimension (idempotent: a
                            vendor/location/day is never inserted twice)
  4. load_facts()         — DELETE this source_month first, then bulk-insert
                            (idempotent: re-running a month never duplicates)
  5. write_load_log()     — stamp one row per month: type, timestamp, counts

KEY DESIGN DECISIONS (quote into the Design Justification Memo)
  * IDEMPOTENCY comes from TWO complementary mechanisms:
      - dimensions: INSERT IGNORE + UNIQUE natural keys -> duplicate dim rows
        are silently skipped.
      - facts: DELETE FROM fact_trips WHERE source_month = ? BEFORE insert ->
        re-loading a month wipes its old rows first, so counts never inflate.
  * The pipeline CHECKS load_log before doing any work. If the month is present
    with status='success', it SKIPS (unless force_reload=True). This is what
    lets the same script serve both the INITIAL load and every INCREMENTAL one.
  * load_type ('initial' vs 'incremental') is decided by whether load_log is
    empty — the first successful month is the initial load, all later ones are
    incremental. This is recorded, not hard-coded per run.
  * Dimensions are loaded with EXPLICIT surrogate keys (from transform's
    deterministic keys), NOT relying on AUTO_INCREMENT, so the key for a given
    natural id is identical across every monthly run.
  * FK safety: dimensions load BEFORE facts, so every surrogate key a fact row
    references already exists.

REQUIREMENTS
    pip install pandas sqlalchemy mysql-connector-python
"""

import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine, text


# ==================================================================
# 1. CONNECTION
# ==================================================================
def connect(user="root", password="YOUR_PASSWORD",
            host="localhost", port=3306, schema="nyc_taxi"):
    """
    Build a SQLAlchemy engine for MySQL. Returns the engine.
    Put your real password in place of YOUR_PASSWORD when you call this.
    """
    url = f"mysql+mysqlconnector://{user}:{password}@{host}:{port}/{schema}"
    engine = create_engine(url)
    with engine.connect() as conn:          # quick connectivity test
        conn.execute(text("SELECT 1"))
    print(f"Connected to MySQL schema '{schema}' on {host}:{port}")
    return engine


# ==================================================================
# 2. LOAD-LOG CHECK  (the "have I seen this month?" question)
# ==================================================================
def already_loaded(engine, source_month):
    """
    Return True if source_month is present in load_log with status='success'.
    This is the gate that makes the pipeline idempotent at the month level.
    """
    q = text("SELECT status FROM load_log WHERE source_month = :m")
    with engine.connect() as conn:
        row = conn.execute(q, {"m": source_month}).fetchone()
    return row is not None and row[0] == "success"


def is_first_load(engine):
    """
    Return True if no successful month has ever been loaded.
    Used to tag the very first run as 'initial', the rest as 'incremental'.
    """
    q = text("SELECT COUNT(*) FROM load_log WHERE status = 'success'")
    with engine.connect() as conn:
        n = conn.execute(q).scalar()
    return n == 0


# ==================================================================
# 3. DIMENSION LOAD  (idempotent via INSERT IGNORE + UNIQUE natural keys)
# ==================================================================
def _insert_ignore(engine, table, df):
    """
    INSERT IGNORE a DataFrame via executemany.
    INSERT IGNORE skips rows whose UNIQUE key already exists -> idempotent.
    Returns number of rows processed.
    """
    if df is None or len(df) == 0:
        return 0
    cols = list(df.columns)
    col_list = ", ".join(f"`{c}`" for c in cols)
    placeholders = ", ".join([f":{c}" for c in cols])
    sql = text(f"INSERT IGNORE INTO `{table}` ({col_list}) "
               f"VALUES ({placeholders})")
    records = df.where(pd.notnull(df), None).to_dict(orient="records")
    with engine.begin() as conn:
        conn.execute(sql, records)
    return len(records)


def load_dimensions(engine, dims):
    """
    Load every dimension with INSERT IGNORE. Skips any entry that is not a
    dimension DataFrame (e.g. 'log', 'source_month', 'fact_trips'), so the
    full transform result dict can be passed in directly.
    """
    print("Loading dimensions (INSERT IGNORE — idempotent)...")
    for table, df in dims.items():
        # only load keys that start with 'dim_' AND are DataFrames
        if not table.startswith("dim_") or not isinstance(df, pd.DataFrame):
            continue
        n = _insert_ignore(engine, table, df)
        print(f"  {table:<20} {n:>8,} rows processed")


# ==================================================================
# 4. FACT LOAD  (idempotent via per-month DELETE, then bulk insert)
# ==================================================================
def load_facts(engine, fact_df, source_month, batch_size=200_000):
    """
    Idempotent, progress-visible per-month fact load for ~3.7M rows.
    1. DELETE this month's rows first (reload-safe).
    2. Insert in batches; each batch commits immediately, so progress is
       visible and no single giant transaction builds up.
    Chosen over LOAD DATA LOCAL INFILE because mysql-connector-python streams
    that path in slow pure-Python (CPU-bound, no server-side activity).
    """
    from sqlalchemy import text

    # Step 1: idempotent wipe of this month
    with engine.begin() as conn:
        deleted = conn.execute(
            text("DELETE FROM fact_trips WHERE source_month = :m"),
            {"m": source_month},
        ).rowcount
    if deleted:
        print(f"  Removed {deleted:,} pre-existing rows for {source_month}.")

    total = len(fact_df)
    print(f"  Inserting {total:,} fact rows in batches of {batch_size:,}...")

    # Step 2: batched insert, commit per batch, print progress
    for start in range(0, total, batch_size):
        batch = fact_df.iloc[start:start + batch_size]
        with engine.begin() as conn:
            batch.to_sql(
                "fact_trips", con=conn, if_exists="append",
                index=False, method="multi", chunksize=5_000,
            )
        done = min(start + batch_size, total)
        print(f"    {done:>10,} / {total:,}  ({done/total*100:4.1f}%)")

    print(f"  Done. Inserted {total:,} fact rows for {source_month}.")
    return total


# ==================================================================
# 5. WRITE LOAD LOG  (one row per month — the control record)
# ==================================================================
def write_load_log(engine, source_month, load_type,
                   raw_count, cleaned_count, loaded_count, status="success"):
    """
    Upsert one control row for this month. Because source_month is UNIQUE,
    a reload REPLACEs the previous log row rather than duplicating it.
    """
    rows_dropped = raw_count - cleaned_count
    sql = text("""
        INSERT INTO load_log
            (source_month, load_type, load_timestamp,
             raw_row_count, cleaned_row_count, loaded_row_count,
             rows_dropped, status)
        VALUES
            (:m, :t, :ts, :raw, :clean, :loaded, :dropped, :status)
        ON DUPLICATE KEY UPDATE
            load_type=VALUES(load_type),
            load_timestamp=VALUES(load_timestamp),
            raw_row_count=VALUES(raw_row_count),
            cleaned_row_count=VALUES(cleaned_row_count),
            loaded_row_count=VALUES(loaded_row_count),
            rows_dropped=VALUES(rows_dropped),
            status=VALUES(status)
    """)
    with engine.begin() as conn:
        conn.execute(sql, {
            "m": source_month, "t": load_type, "ts": datetime.now(),
            "raw": int(raw_count), "clean": int(cleaned_count),
            "loaded": int(loaded_count), "dropped": int(rows_dropped),
            "status": status,
        })
    print(f"  load_log updated: {source_month} [{load_type}] status={status}")


# ==================================================================
# ORCHESTRATOR — one call per month
# ==================================================================
def load_month(engine, transform_result, source_month,
               raw_count, cleaned_count, force_reload=False):
    """
    Full load for one month. `transform_result` is the dict returned by
    transform.transform_month(). Handles the initial-vs-incremental decision,
    the load_log gate, and all idempotency.
    """
    print("=" * 55)
    print(f"  LOAD — {source_month}")
    print("=" * 55)

    # --- Gate: has this month already been loaded successfully? ---
    if already_loaded(engine, source_month) and not force_reload:
        print(f"  {source_month} already loaded (status=success). Skipping.")
        print(f"  (pass force_reload=True to reload it.)")
        return

    load_type = "initial" if is_first_load(engine) else "incremental"
    print(f"  Load type: {load_type}")

    # --- Split transform output into dimensions vs fact ---
    fact_df = transform_result["fact_trips"]
    dims = {k: v for k, v in transform_result.items() if k != "fact_trips"}

    # --- Load in FK-safe order: dimensions first, then facts ---
    load_dimensions(engine, dims)
    loaded = load_facts(engine, fact_df, source_month)

    # --- Record the control row ---
    write_load_log(engine, source_month, load_type,
                   raw_count, cleaned_count, loaded)
    print(f"  DONE — {source_month}\n")


# ==================================================================
# RECONCILIATION  (Deliverable 6 — generated by the pipeline itself)
# ==================================================================
def reconciliation_report(engine):
    """
    Prove the warehouse total equals the sum of each month's contribution,
    and that fact row counts match what load_log recorded per month.
    """
    q = text("""
        SELECT l.source_month, l.load_type,
               l.raw_row_count, l.cleaned_row_count,
               l.loaded_row_count,
               (SELECT COUNT(*) FROM fact_trips f
                 WHERE f.source_month = l.source_month) AS actual_fact_rows
        FROM load_log l
        ORDER BY l.source_month
    """)
    df = pd.read_sql(q, engine)
    total = pd.read_sql(text("SELECT COUNT(*) AS n FROM fact_trips"),
                        engine)["n"].iloc[0]
    print("=" * 70)
    print("  RECONCILIATION REPORT")
    print("=" * 70)
    print(df.to_string(index=False))
    print("-" * 70)
    print(f"  Sum of per-month loaded_row_count : "
          f"{df['loaded_row_count'].sum():,}")
    print(f"  Actual total rows in fact_trips   : {total:,}")
    match = df['loaded_row_count'].sum() == total
    print(f"  MATCH: {match}  "
          f"({'no data lost/duplicated' if match else 'MISMATCH — investigate'})")
    print("=" * 70)
    return df


# ==================================================================
# USAGE (in Jupyter) — end-to-end for one month
# ==================================================================
if __name__ == "__main__":
    import pandas as pd
    import transform as T

    engine = connect(password="YOUR_PASSWORD")     # <-- your real password

    year, month = 2026, 1
    source_month = f"{year}-{month:02d}"

    raw = pd.read_parquet(f"yellow_tripdata_{source_month}.parquet")
    raw_count = len(raw)

    result = T.transform_month(
        raw, year, month,
        zone_csv="taxi_zone_lookup.csv",
        weather_csv="weather_central_park.csv",
    )
    cleaned_count = len(result["fact_trips"])

    load_month(engine, result, source_month, raw_count, cleaned_count)
    reconciliation_report(engine)

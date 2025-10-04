# acs_bronze_run_log_utils_combined.py
# Unified run-log utilities for ACS Bronze pipelines.
# Covers: ensure_tables, start_run, finalize_run, start_unit, complete_unit, skip_unit, fail_unit, merge_summary, retry
# Notes:
# - Assumes a SparkSession named `spark` is available in the caller's environment (Microsoft Fabric / PySpark).
# - Writes to Delta tables in the Lakehouse 'Tables' area using schema 'Bronze':
#     Bronze.run_log_summary  (one row per pipeline run_id)
#     Bronze.run_log_detail   (one row per unit within a run)
# - Idempotent MERGE logic: re-running with the same (run_id, unit_id) will upsert rather than duplicate.
# - Timestamps are stored as TIMESTAMP. Status values are constrained to a controlled list.

from typing import Optional, Dict, Any
from datetime import datetime

# -----------------------------
# Helpers
# -----------------------------
_VALID_STATUSES = ["running", "succeeded", "failed", "skipped", "partial", "cancelled"]

def _now_utc_str() -> str:
    # Spark expects ISO8601-like string for to_timestamp
    return datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

def _fmt(v):
    # Simple literal escaper for SQL strings
    if v is None:
        return "NULL"
    return "'" + str(v).replace("'", "''") + "'"

# -----------------------------
# DDL
# -----------------------------
def ensure_tables(spark) -> None:
    """Create the Bronze.run_log_summary and Bronze.run_log_detail tables if they do not exist."""
    spark.sql("""CREATE SCHEMA IF NOT EXISTS Bronze""")

# -     status = running|succeeded|failed|partial|cancelled
# -     extra = JSON for any extras
    spark.sql("""
    CREATE TABLE IF NOT EXISTS Bronze.run_log_summary (
        run_id              STRING,
        pipeline_name       STRING,
        notebook_name       STRING,
        vintage             STRING,
        started_at          TIMESTAMP,
        ended_at            TIMESTAMP,
        status              STRING,
        total_units         INT,
        units_started       INT,
        units_succeeded     INT,
        units_failed        INT,
        units_skipped       INT,
        rows_written        BIGINT,
        bytes_written       BIGINT,
        error_message       STRING,
        retries             INT,
        extra               STRING
    )
    USING DELTA
    TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true, delta.autoOptimize.autoCompact = true)
    """)

 # -        unit_id = stable id for a unit of work (e.g., 'TX_state', 'AL_county_001')
 # -        unit_name = human readable
 # -        geography_level = state|county|zcta|tract (optional)
 # -        state_fips = optional
 # -        status = running|succeeded|failed|skipped
 # -        attempt = 1,2,3.. for retries
 # -        extra = JSON
    spark.sql("""
    CREATE TABLE IF NOT EXISTS Bronze.run_log_detail (
        run_id          STRING,
        unit_id         STRING,
        unit_name       STRING,
        geography_level STRING,
        state_fips      STRING,
        started_at      TIMESTAMP,
        ended_at        TIMESTAMP,
        status          STRING,
        rows_written    BIGINT,
        bytes_written   BIGINT,
        error_message   STRING,
        attempt         INT,
        extra           STRING
    )
    USING DELTA
    TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true, delta.autoOptimize.autoCompact = true)
    """)

# -----------------------------
# Summary (run-level)
# -----------------------------
def start_run(spark,
              run_id: str,
              pipeline_name: str,
              notebook_name: str,
              vintage: Optional[str] = None,
              total_units: Optional[int] = None,
              extra_json: Optional[str] = None) -> None:
    """Upsert a new run in 'running' state."""
    ensure_tables(spark)
    now = _now_utc_str()
    spark.sql(f"""
    MERGE INTO Bronze.run_log_summary AS t
    USING (SELECT
             {_fmt(run_id)}      AS run_id,
             {_fmt(pipeline_name)} AS pipeline_name,
             {_fmt(notebook_name)} AS notebook_name,
             {_fmt(vintage)}       AS vintage,
             to_timestamp({_fmt(now)}) AS started_at,
             CAST(NULL AS TIMESTAMP)   AS ended_at,
             'running'                 AS status,
             CAST({_fmt(total_units)} AS INT) AS total_units,
             0 AS units_started,
             0 AS units_succeeded,
             0 AS units_failed,
             0 AS units_skipped,
             0 AS rows_written,
             0 AS bytes_written,
             CAST(NULL AS STRING) AS error_message,
             0 AS retries,
             {_fmt(extra_json)}   AS extra) s
    ON t.run_id = s.run_id
    WHEN MATCHED THEN UPDATE SET
        pipeline_name = s.pipeline_name,
        notebook_name = s.notebook_name,
        vintage       = s.vintage,
        started_at    = COALESCE(t.started_at, s.started_at),
        status        = 'running',
        total_units   = COALESCE(s.total_units, t.total_units),
        extra         = COALESCE(s.extra, t.extra)
    WHEN NOT MATCHED THEN
        INSERT *;
    """)

def finalize_run(spark,
                 run_id: str,
                 status: str,
                 error_message: Optional[str] = None) -> None:
    """Mark run as finished with provided status; recompute unit aggregates before closing."""
    if status not in _VALID_STATUSES:
        raise ValueError(f"Invalid status: {status}")
    ensure_tables(spark)
    merge_summary(spark, run_id)  # refresh aggregates from detail
    now = _now_utc_str()
    spark.sql(f"""
    UPDATE Bronze.run_log_summary
    SET ended_at = to_timestamp({_fmt(now)}),
        status = {_fmt(status)},
        error_message = {_fmt(error_message)}
    WHERE run_id = {_fmt(run_id)}
    """)

# -----------------------------
# Detail (unit-level)
# -----------------------------
def _bump_started(spark, run_id: str):
    spark.sql(f"""
    UPDATE Bronze.run_log_summary
    SET units_started = COALESCE(units_started,0) + 1
    WHERE run_id = {_fmt(run_id)}
    """)

def _bump(spark, run_id: str, col: str):
    spark.sql(f"""
    UPDATE Bronze.run_log_summary
    SET {col} = COALESCE({col},0) + 1
    WHERE run_id = {_fmt(run_id)}
    """)

def start_unit(spark,
               run_id: str,
               unit_id: str,
               unit_name: Optional[str] = None,
               geography_level: Optional[str] = None,
               state_fips: Optional[str] = None,
               attempt: int = 1,
               extra_json: Optional[str] = None) -> None:
    """Upsert unit row into 'running' with started_at; increments units_started once per first attempt."""
    ensure_tables(spark)
    now = _now_utc_str()
    # If the (run_id, unit_id, attempt) exists, keep started_at; else insert.
    spark.sql(f"""
    MERGE INTO Bronze.run_log_detail AS t
    USING (SELECT
             {_fmt(run_id)}  AS run_id,
             {_fmt(unit_id)} AS unit_id,
             {_fmt(unit_name)} AS unit_name,
             {_fmt(geography_level)} AS geography_level,
             {_fmt(state_fips)} AS state_fips,
             to_timestamp({_fmt(now)}) AS started_at,
             CAST(NULL AS TIMESTAMP) AS ended_at,
             'running' AS status,
             CAST(NULL AS BIGINT) AS rows_written,
             CAST(NULL AS BIGINT) AS bytes_written,
             CAST(NULL AS STRING) AS error_message,
             CAST({attempt} AS INT) AS attempt,
             {_fmt(extra_json)} AS extra) s
    ON t.run_id = s.run_id AND t.unit_id = s.unit_id AND t.attempt = s.attempt
    WHEN MATCHED THEN UPDATE SET
        unit_name = COALESCE(s.unit_name, t.unit_name),
        geography_level = COALESCE(s.geography_level, t.geography_level),
        state_fips = COALESCE(s.state_fips, t.state_fips),
        status = 'running',
        started_at = COALESCE(t.started_at, s.started_at),
        extra = COALESCE(s.extra, t.extra)
    WHEN NOT MATCHED THEN INSERT *;
    """)
    if attempt == 1:
        _bump_started(spark, run_id)

def complete_unit(spark,
                  run_id: str,
                  unit_id: str,
                  attempt: int = 1,
                  rows_written: Optional[int] = None,
                  bytes_written: Optional[int] = None,
                  extra_json: Optional[str] = None) -> None:
    """Mark unit as succeeded and accumulate rows/bytes into summary."""
    ensure_tables(spark)
    now = _now_utc_str()
    spark.sql(f"""
    UPDATE Bronze.run_log_detail
    SET ended_at = to_timestamp({_fmt(now)}),
        status = 'succeeded',
        rows_written = COALESCE(rows_written,0) + COALESCE({rows_written if rows_written is not None else 'NULL'},0),
        bytes_written = COALESCE(bytes_written,0) + COALESCE({bytes_written if bytes_written is not None else 'NULL'},0),
        extra = COALESCE({_fmt(extra_json)}, extra)
    WHERE run_id = {_fmt(run_id)} AND unit_id = {_fmt(unit_id)} AND attempt = {attempt}
    """)
    _bump(spark, run_id, "units_succeeded")
    spark.sql(f"""
    UPDATE Bronze.run_log_summary
    SET rows_written = COALESCE(rows_written,0) + COALESCE({rows_written if rows_written is not None else 'NULL'},0),
        bytes_written = COALESCE(bytes_written,0) + COALESCE({bytes_written if bytes_written is not None else 'NULL'},0)
    WHERE run_id = {_fmt(run_id)}
    """)

def skip_unit(spark,
              run_id: str,
              unit_id: str,
              attempt: int = 1,
              reason: Optional[str] = None,
              extra_json: Optional[str] = None) -> None:
    """Mark unit as skipped."""
    ensure_tables(spark)
    now = _now_utc_str()
    spark.sql(f"""
    UPDATE Bronze.run_log_detail
    SET ended_at = to_timestamp({_fmt(now)}),
        status = 'skipped',
        error_message = {_fmt(reason)},
        extra = COALESCE({_fmt(extra_json)}, extra)
    WHERE run_id = {_fmt(run_id)} AND unit_id = {_fmt(unit_id)} AND attempt = {attempt}
    """)
    _bump(spark, run_id, "units_skipped")

def fail_unit(spark,
              run_id: str,
              unit_id: str,
              attempt: int = 1,
              error_message: Optional[str] = None,
              extra_json: Optional[str] = None) -> None:
    """Mark unit as failed with an error message."""
    ensure_tables(spark)
    now = _now_utc_str()
    spark.sql(f"""
    UPDATE Bronze.run_log_detail
    SET ended_at = to_timestamp({_fmt(now)}),
        status = 'failed',
        error_message = {_fmt(error_message)},
        extra = COALESCE({_fmt(extra_json)}, extra)
    WHERE run_id = {_fmt(run_id)} AND unit_id = {_fmt(unit_id)} AND attempt = {attempt}
    """)
    _bump(spark, run_id, "units_failed")

# -----------------------------
# Aggregation / Merge
# -----------------------------
def merge_summary(spark, run_id):
    """
    Recompute aggregates in summary from detail rows for this run.
    Robust to first-run / zero-unit scenarios and sessions where the detail table isn't present yet.
    """
    ensure_tables(spark)
    # If the summary row isn't there yet, nothing to do.
    if spark.sql(f"SELECT 1 FROM Bronze.run_log_summary WHERE run_id = {_fmt(run_id)} LIMIT 1").count() == 0:
        return
    # If the detail table doesn't exist yet (first run or DDL not materialized), bail out gracefully.
    if not spark.catalog.tableExists("Bronze.run_log_detail"):
        # No detail table: keep existing summary counters; caller's finalize_run will set status.
        return
    # If there are no detail rows for this run_id, nothing to aggregate.
    if spark.sql(f"SELECT 1 FROM Bronze.run_log_detail WHERE run_id = {_fmt(run_id)} LIMIT 1").count() == 0:
        return
    # Build aggregate metrics from detail (broad Spark compatibility; no COUNT_IF)
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW _run_agg AS
        SELECT
            run_id,
            SUM(CASE WHEN status IS NOT NULL THEN 1 ELSE 0 END) AS units_any,
            SUM(CASE WHEN status = 'running'   THEN 1 ELSE 0 END) AS running_cnt,
            SUM(CASE WHEN status = 'succeeded' THEN 1 ELSE 0 END) AS succeeded_cnt,
            SUM(CASE WHEN status = 'failed'    THEN 1 ELSE 0 END) AS failed_cnt,
            SUM(CASE WHEN status = 'skipped'   THEN 1 ELSE 0 END) AS skipped_cnt,
            SUM(COALESCE(rows_written, 0)) AS rows_sum,
            SUM(COALESCE(bytes_written, 0)) AS bytes_sum
        FROM Bronze.run_log_detail
        WHERE run_id = {_fmt(run_id)}
        GROUP BY run_id
    """)
    # Update existing summary row using MERGE (Delta-compatible)
    spark.sql("""
        MERGE INTO Bronze.run_log_summary s
        USING _run_agg a
        ON s.run_id = a.run_id
        WHEN MATCHED THEN UPDATE SET
            s.units_started   = COALESCE(a.units_any,     s.units_started),
            s.units_succeeded = COALESCE(a.succeeded_cnt, s.units_succeeded),
            s.units_failed    = COALESCE(a.failed_cnt,    s.units_failed),
            s.units_skipped   = COALESCE(a.skipped_cnt,   s.units_skipped),
            s.rows_written    = COALESCE(a.rows_sum,      s.rows_written),
            s.bytes_written   = COALESCE(a.bytes_sum,     s.bytes_written)
    """)
    # Derived status update; safe when detail exists.
    spark.sql(f"""
        UPDATE Bronze.run_log_summary
        SET status = CASE
            WHEN units_failed > 0 AND units_succeeded > 0 THEN 'partial'
            WHEN units_failed = 0 THEN 'succeeded'
            ELSE status
        END
        WHERE run_id = {_fmt(run_id)}
    """)

# -----------------------------
# Retry
# -----------------------------
def retry(spark,
          run_id: str,
          unit_id: str,
          from_attempt: int,
          to_attempt: int,
          reason: Optional[str] = None) -> None:
    """Record a retry by copying metadata from a failed/previous attempt and incrementing summary.retries."""
    ensure_tables(spark)
    # Duplicate the detail row structure with new attempt and reset status to 'running' (start_unit will set timestamps).
    # Here we only bump the retry counter and optionally annotate the prior attempt.
    spark.sql(f"""
    UPDATE Bronze.run_log_summary
    SET retries = COALESCE(retries,0) + 1
    WHERE run_id = {_fmt(run_id)}
    """)
    spark.sql(f"""
    UPDATE Bronze.run_log_detail
    SET error_message = CONCAT(COALESCE(error_message,''), CASE WHEN { _fmt(reason) } IS NULL THEN '' ELSE '\nRetry: ' || {_fmt(reason)} END)
    WHERE run_id = {_fmt(run_id)} AND unit_id = {_fmt(unit_id)} AND attempt = {from_attempt}
    """)
    # The caller should follow with start_unit(..., attempt=to_attempt) to begin the new attempt.

# -----------------------------
# Convenience query helpers
# -----------------------------
def get_run(spark, run_id: str):
    return spark.sql(f"SELECT * FROM Bronze.run_log_summary WHERE run_id = {_fmt(run_id)}")

def get_run_detail(spark, run_id: str):
    return spark.sql(f"SELECT * FROM Bronze.run_log_detail WHERE run_id = {_fmt(run_id)} ORDER BY unit_id, attempt")

__all__ = [
    'ensure_tables',
    'start_run',
    'finalize_run',
    'start_unit',
    'complete_unit',
    'skip_unit',
    'fail_unit',
    'merge_summary',
    'retry',
    'get_run',
    'get_run_detail'
]

# =========================================================
# ONE-TIME BACKFILL + RESUME PLAN (Fabric / PySpark)
# Bronze: ACS 5-year (state + county)
# - Adapts to existing run-log schema (state_fips/county_fips vs state/county)
# - Uses explicit schemas for all local list -> DataFrame conversions
# =========================================================

from pyspark.sql import functions as F, types as T
from pyspark.sql.utils import AnalysisException
import os, requests

# ---------- CONFIG ----------
VINTAGE         = os.getenv("ACS_VINTAGE", "2022")
DATASET         = "acs/acs5"
BASE_FILES_PATH = "Files/Bronze/acs_5yr_estimates"         # partitioned Parquet already landed
RUNLOG_PATH     = "Files/Bronze/metadata/run_log_delta"    # path-based Delta run-log
CURATED_TABLES_ABFSS = (
    "abfss://eb839f94-4ea2-408b-aae1-1e942045b263@onelake.dfs.fabric.microsoft.com/"
    "2d9b734c-dc6c-4bed-acc5-6a7d80071788/Tables/Bronze/acs_curated_tables"
)

# Optional API key for geo lookups (not strictly required)
def _get_secret():
    try:
        from notebookutils import mssparkutils
        v = mssparkutils.credentials.getSecret("Census", "ApiKey")
        return v.strip().strip('"').strip("'") if v else None
    except Exception:
        v = os.getenv("CENSUS_API_KEY")
        return v.strip().strip('"').strip("'") if v else None
CENSUS_API_KEY = _get_secret()

# ---------- HELPERS ----------
def _files_path_exists(path: str) -> bool:
    try:
        from notebookutils import mssparkutils
        return mssparkutils.fs.exists(path)
    except Exception:
        try:
            spark.read.parquet(path).limit(0).count()
            return True
        except Exception:
            return False

def _read_runlog_schema_or_init(path: str):
    """Read existing Delta schema if present; otherwise create default WITH FIPS columns."""
    try:
        df = spark.read.format("delta").load(path).limit(0)
        return df.schema, True
    except Exception:
        schema = T.StructType([
            T.StructField("vintage",         T.StringType(),  False),
            T.StructField("table_id",        T.StringType(),  False),
            T.StructField("geography_level", T.StringType(),  False),  # 'state' or 'county'
            T.StructField("state_fips",      T.StringType(),  True),
            T.StructField("county_fips",     T.StringType(),  True),
            T.StructField("status",          T.StringType(),  False),  # e.g. 'DONE'
            T.StructField("updated_at",      T.TimestampType(), False),
        ])
        spark.createDataFrame([], schema).write.format("delta").mode("ignore").save(path)
        return schema, False

def _present_normalized(df):
    """Normalize PRESENT columns from Parquet to canonical names: vintage, table_id, geography_level, state, county."""
    for c in df.columns:
        df = df.withColumnRenamed(c, c.lower())
    def pick(*names):
        cols = [F.col(n) for n in names if n in df.columns]
        return F.coalesce(*cols) if cols else F.lit(None)
    df = df.select(
        (F.col("vintage").cast("string") if "vintage" in df.columns else F.lit(VINTAGE)).alias("vintage"),
        pick("table_id","table").cast("string").alias("table_id"),
        pick("geography_level","geo_level","level").cast("string").alias("geography_level"),
        pick("state","state_fips","statefp").cast("string").alias("state"),
        pick("county","county_fips","countyfp").cast("string").alias("county"),
    )
    df = df.withColumn("state",  F.when(F.col("state").isNotNull(),  F.lpad(F.col("state"),  2, "0")))
    df = df.withColumn("county", F.when(F.col("county").isNotNull(), F.lpad(F.col("county"), 3, "0")))
    return (df.where(F.col("table_id").isNotNull() & F.col("geography_level").isNotNull())
              .dropDuplicates())

# Minimal Census helper for state/county lists
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "Fabric-ACS-Bronze/1.0"})
BASE_URL = f"https://api.census.gov/data/{VINTAGE}/{DATASET}"
def census_query_generic(get_vars, geo_kwargs, timeout=60):
    params = {"get": ",".join(get_vars)}
    if CENSUS_API_KEY:
        params["key"] = CENSUS_API_KEY
    params.update(geo_kwargs)
    r = SESSION.get(BASE_URL, params=params, timeout=timeout)
    r.raise_for_status()
    header, *rows = r.json()
    return [dict(zip(header, rr)) for rr in rows]

# ---------- 0) Read or init RUN-LOG, detect naming style ----------
runlog_schema, existed = _read_runlog_schema_or_init(RUNLOG_PATH)
runlog_cols = [f.name for f in runlog_schema.fields]
USE_FIPS = ("state_fips" in runlog_cols)  # True if run-log expects state_fips/county_fips

# ---------- 1) PRESENT: derive what already landed ----------
if _files_path_exists(BASE_FILES_PATH):
    raw_present = spark.read.parquet(BASE_FILES_PATH)
    present_norm = _present_normalized(raw_present)  # vintage, table_id, geography_level, state, county
else:
    present_norm = spark.createDataFrame([], T.StructType([
        T.StructField("vintage",         T.StringType(), True),
        T.StructField("table_id",        T.StringType(), True),
        T.StructField("geography_level", T.StringType(), True),
        T.StructField("state",           T.StringType(), True),
        T.StructField("county",          T.StringType(), True),
    ]))

# Build staging to match run-log schema
if USE_FIPS:
    staging = (present_norm
               .withColumnRenamed("state",  "state_fips")
               .withColumnRenamed("county", "county_fips")
               .withColumn("status", F.lit("DONE"))
               .withColumn("updated_at", F.current_timestamp()))
    key_join = """
      t.vintage = s.vintage AND t.table_id = s.table_id AND t.geography_level = s.geography_level
      AND t.state_fips <=> s.state_fips AND t.county_fips <=> s.county_fips
    """
else:
    staging = (present_norm
               .withColumn("status", F.lit("DONE"))
               .withColumn("updated_at", F.current_timestamp()))
    key_join = """
      t.vintage = s.vintage AND t.table_id = s.table_id AND t.geography_level = s.geography_level
      AND t.state <=> s.state AND t.county <=> s.county
    """

staging.createOrReplaceTempView("staging_runlog")

# Ensure run-log exists (already done by _read_runlog_schema_or_init), then MERGE
spark.sql(f"""
MERGE INTO delta.`{RUNLOG_PATH}` AS t
USING staging_runlog AS s
ON {key_join}
WHEN NOT MATCHED THEN INSERT *
""")

# ---------- 2) EXPECTED: curated tables × (states + counties) ----------
# curated table ids
tables_df = (spark.read.format("delta").load(CURATED_TABLES_ABFSS)
             .select(F.col("table").alias("table_id")).distinct())
table_ids = [str(r.table_id) for r in tables_df.collect()]

if not table_ids:
    raise ValueError("No curated tables found. Verify the ABFSS path to Bronze/acs_curated_tables.")

# states
state_rows = census_query_generic(["NAME"], {"for": "state:*"})
state_list = sorted([str(r["state"]).zfill(2) for r in state_rows if str(r.get("state","")).isdigit()])
if not state_list:
    raise ValueError("No states returned from Census API. Check network/API key (optional) and VINTAGE/DATASET.")

# --- explicit schemas to avoid inference problems ---
schema_exp_state = T.StructType([
    T.StructField("vintage",         T.StringType(), True),
    T.StructField("table_id",        T.StringType(), True),
    T.StructField("geography_level", T.StringType(), True),
    T.StructField("state",           T.StringType(), True),
    T.StructField("county",          T.StringType(), True),  # nullable for state rows
])
schema_exp_county_ref = T.StructType([
    T.StructField("vintage",         T.StringType(), True),
    T.StructField("geography_level", T.StringType(), True),
    T.StructField("state",           T.StringType(), True),
    T.StructField("county",          T.StringType(), True),
])
schema_table_only = T.StructType([T.StructField("table_id", T.StringType(), True)])

# Expected STATE units (county=None -> fine because schema is explicit)
exp_state_data = [(str(VINTAGE), t, "state", ss, None) for t in table_ids for ss in state_list]
exp_state = spark.createDataFrame(exp_state_data, schema_exp_state)

# County refs once per state (explicit schema)
exp_county_rows = []
for ss in state_list:
    for rr in census_query_generic(["NAME"], {"for": "county:*", "in": f"state:{ss}"}):
        exp_county_rows.append((str(VINTAGE), "county", ss, str(rr["county"]).zfill(3)))
exp_county_ref = spark.createDataFrame(exp_county_rows, schema_exp_county_ref).dropDuplicates()

# Cross with tables to get per-table county UoWs (explicit schema for table list)
tables_only = spark.createDataFrame([(t,) for t in table_ids], schema_table_only)
exp_county = tables_only.crossJoin(exp_county_ref)

expected_plain = exp_state.unionByName(
    exp_county.select("vintage","table_id","geography_level","state","county")
)

# ---------- 3) MISSING = EXPECTED - PRESENT ----------
missing = (
    expected_plain.alias("e")
    .join(present_norm.alias("p"),
          on=[
              F.col("e.vintage") == F.col("p.vintage"),
              F.col("e.table_id") == F.col("p.table_id"),
              F.col("e.geography_level") == F.col("p.geography_level"),
              F.col("e.state") == F.col("p.state"),
              F.col("e.county").eqNullSafe(F.col("p.county")),
          ],
          how="left_anti")
)

# Provide both plain and FIPS-style aliases for convenience
resume_targets = (missing
    .withColumn("state_fips",  F.col("state"))
    .withColumn("county_fips", F.col("county"))
)
resume_targets.createOrReplaceTempView("resume_targets")  # vintage, table_id, geography_level, state, county, state_fips, county_fips

# Optional UI summaries
try:
    print("==== RESUME PLAN (units not yet landed) ====")
    display(
        resume_targets.groupBy("table_id","geography_level")
                      .agg(F.count("*").alias("remaining_units"))
                      .orderBy("table_id","geography_level")
    )
    display(resume_targets.orderBy("table_id","geography_level","state","county"))
except NameError:
    pass

# ---------- HOW TO USE IN INGESTION ----------
# 1) spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
# 2) work = work.join(spark.table("resume_targets"),
#                     on=["vintage","table_id","geography_level","state","county"],
#                     how="inner")
# 3) Write only the missing partitions, and after each success MERGE a DONE row into delta.`{RUNLOG_PATH}`
#    using the same key set your run-log uses (state_fips/county_fips or state/county).

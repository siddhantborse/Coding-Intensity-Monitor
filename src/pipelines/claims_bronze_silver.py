from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog", "coding_intensity")   # set in pipeline settings
LANDING = f"/Volumes/{CATALOG}/landing"

# ---------- BRONZE: raw, exactly as received ----------
CLAIM_SCHEMA = (
    "claim_id STRING, claim_version INT, claim_status STRING, member_id STRING, age INT, "
    "sex STRING, plan_id STRING, provider_id STRING, state STRING, admit_date DATE, "
    "discharge_date DATE, los INT, drg_code STRING, drg_family STRING, severity INT, "
    "principal_dx STRING, secondary_dx ARRAY<STRING>, billed_amount DOUBLE, "
    "paid_amount DOUBLE, submitted_ts TIMESTAMP, _rescued_data STRING")


def read_landing(folder, source_name):
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("rescuedDataColumn", "_rescued_data")
            .schema(CLAIM_SCHEMA)
            .load(f"{LANDING}/{folder}")
            .withColumn("ingest_source", F.lit(source_name))
            .withColumn("source_file", F.col("_metadata.file_path"))
            .withColumn("ingested_at", F.current_timestamp()))


dp.create_streaming_table(name=f"{CATALOG}.bronze.claims",
                          comment="Raw claims from batch and streaming landing zones")


@dp.append_flow(target=f"{CATALOG}.bronze.claims", name="bronze_from_batch")
def bronze_from_batch():
    return read_landing("batch_claims", "batch")


@dp.append_flow(target=f"{CATALOG}.bronze.claims", name="bronze_from_stream")
def bronze_from_stream():
    return read_landing("stream_claims", "stream")


# ---------- SILVER: quality rules ----------
RULES = {
    "has_claim_id":    "claim_id IS NOT NULL",
    "valid_version":   "claim_version >= 1",
    "valid_severity":  "severity IN (1, 2, 3)",
    "valid_los":       "los >= 1",
    "valid_dates":     "discharge_date >= admit_date",
    "valid_amounts":   "billed_amount > 0 AND paid_amount >= 0",
    "has_keys":        "provider_id IS NOT NULL AND drg_code IS NOT NULL",
    "no_rescued_data": "_rescued_data IS NULL",
}
# NULL is neither true nor false -> force it to false so NULLs count as failures
SAFE_RULES = {k: f"coalesce({v}, false)" for k, v in RULES.items()}
QUARANTINE_FILTER = "NOT (" + " AND ".join(SAFE_RULES.values()) + ")"


@dp.temporary_view(comment="Bronze rows that pass every quality rule")
@dp.expect_all_or_drop(SAFE_RULES)
@dp.expect("paid_not_above_billed", "paid_amount <= billed_amount")   # warn only
def claims_clean():
    return spark.readStream.table(f"{CATALOG}.bronze.claims")


@dp.table(name=f"{CATALOG}.silver.claims_quarantine",
          comment="Rows that failed at least one quality rule")
def claims_quarantine():
    return spark.readStream.table(f"{CATALOG}.bronze.claims").filter(QUARANTINE_FILTER)


# ---------- SILVER: latest version of each claim ----------
dp.create_streaming_table(name=f"{CATALOG}.silver.claims",
                          comment="One row per claim: the latest version")

dp.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.claims",
    source="claims_clean",
    keys=["claim_id"],
    sequence_by=F.struct("claim_version", "submitted_ts"),   # higher version wins; ties by time
    stored_as_scd_type=1,
    except_column_list=["_rescued_data"],
)
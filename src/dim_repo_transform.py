import os
import logging
import uuid
from datetime import datetime, timezone

import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from dotenv import load_dotenv


if os.getenv("ENV", "dev") != "prod":
    load_dotenv()


S3_BUCKET = os.getenv("S3_BUCKET")
SILVER_PREFIX = os.getenv("SILVER_PREFIX")
GOLD_PREFIX = os.getenv("GOLD_PREFIX")

if not all([S3_BUCKET, SILVER_PREFIX, GOLD_PREFIX]):
    raise ValueError("Missing required environment variables.")


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


repo_metadata_silver_path = f"s3a://{S3_BUCKET}/{SILVER_PREFIX}/repo_metadata/"
dim_repo_gold_path = f"s3a://{S3_BUCKET}/{GOLD_PREFIX}/dim_repo/"

DIM_REPO_COLUMNS = [
    "repo_id",
    "repo_full_name",
    "github_canonical_full_name",
    "repo_url",
    "description",
    "owner_id",
    "owner_login",
    "org_id",
    "main_language",
    "homepage_url",
    "created_at",
    "updated_at",
    "pushed_at",
    "size_kb",
    "network_count",
    "open_issues_count",
    "stargazers_count",
    "subscribers_count",
    "snapshot_date",
]


def create_spark_session():
    # JAR packages and S3A/Delta config are supplied by spark-submit
    # (see dags/github_transform_dag.py's SPARK_PACKAGES/SPARK_CONF) —
    # nothing to configure here, just attach to the already-configured session.
    return (
        SparkSession.builder
        .appName("dim_repo_transform")
        .getOrCreate()
    )


def read_repo_metadata_silver(spark):
    logger.info(f"Reading silver repo metadata from {repo_metadata_silver_path}")
    return spark.read.format("delta").load(repo_metadata_silver_path)


def transform_dim_repo(repo_metadata_df):
    # Grain: one row per repo_id, the single latest snapshot. Latest is
    # highest batch_date, tie-broken by bronze_ingested_at — same recency
    # rule repo_transform.py's own dedupe() and enrich_with_repo_id() use.
    window_spec = (
        Window
        .partitionBy("repo_id")
        .orderBy(F.col("batch_date").desc(), F.col("bronze_ingested_at").desc())
    )

    return (
        repo_metadata_df
        .withColumn("rn", F.row_number().over(window_spec))
        .filter(F.col("rn") == 1)
        .withColumnRenamed("batch_date", "snapshot_date")
        .select(*DIM_REPO_COLUMNS)
    )


def run_data_quality_checks(df, job_run_id):
    required_columns = ["repo_id", "repo_full_name", "snapshot_date"]

    metrics = (
        df.agg(
            F.count("*").alias("row_count"),
            F.countDistinct("repo_id").alias("distinct_repo_count"),

            *[
                F.sum(
                    F.when(F.col(col_name).isNull(), 1).otherwise(0)
                ).alias(f"{col_name}_null_count")
                for col_name in required_columns
            ],
        )
        .first()
    )

    row_count = metrics["row_count"]
    distinct_repo_count = metrics["distinct_repo_count"]
    logger.info(
        f"job_run_id={job_run_id} row_count={row_count} "
        f"distinct_repo_count={distinct_repo_count}"
    )

    if row_count == 0:
        raise ValueError("Data quality check failed: dim_repo DataFrame is empty.")

    if row_count != distinct_repo_count:
        raise ValueError(
            f"Data quality check failed: grain violated, row_count={row_count} "
            f"!= distinct_repo_count={distinct_repo_count}"
        )

    for col_name in required_columns:
        null_count = metrics[f"{col_name}_null_count"]
        logger.info(f"job_run_id={job_run_id} null_count_{col_name}={null_count}")

        if null_count > 0:
            raise ValueError(
                f"Data quality check failed: column {col_name} has {null_count} null values."
            )

    return row_count


def write_gold_data(df):
    logger.info(f"Writing dim_repo gold data to {dim_repo_gold_path}")

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(dim_repo_gold_path)
    )


def main():
    spark = None
    job_run_id = str(uuid.uuid4())
    job_start_time = datetime.now(timezone.utc)

    logger.info(
        f"job_run_id={job_run_id} status=STARTED "
        f"start_time={job_start_time.isoformat()}"
    )

    try:
        spark = create_spark_session()

        repo_metadata_df = read_repo_metadata_silver(spark)
        dim_repo_df = transform_dim_repo(repo_metadata_df)

        row_count = run_data_quality_checks(dim_repo_df, job_run_id)

        write_gold_data(dim_repo_df)

        job_end_time = datetime.now(timezone.utc)
        logger.info(
            f"job_run_id={job_run_id} status=SUCCESS "
            f"start_time={job_start_time.isoformat()} "
            f"end_time={job_end_time.isoformat()} "
            f"row_count_written={row_count}"
        )

    except Exception as e:
        job_end_time = datetime.now(timezone.utc)
        logger.exception(
            f"job_run_id={job_run_id} status=FAILED "
            f"start_time={job_start_time.isoformat()} "
            f"end_time={job_end_time.isoformat()} "
            f"error={str(e)}"
        )
        raise

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()

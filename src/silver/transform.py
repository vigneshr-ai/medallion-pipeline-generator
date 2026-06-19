# src/silver/transform.py
"""
Silver Layer: Clean, rename, cast and filter raw Bronze data.
Applies S2T_Mapping transformations for layer=silver.
Runs DQ checks before writing. No business logic here.
"""

import logging
import yaml
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session
from src.dq.dq_checks import run_dq_checks

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def load_config(config_path: str = "config/pipeline_config.yaml") -> dict:
    """Load pipeline configuration from YAML."""
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


def apply_transformations(df: DataFrame) -> DataFrame:
    """
    Apply Silver layer transformations from S2T_Mapping.
    Source: S2T_Mapping sheet, layer=silver

    Transformations applied:
    - cust_id       → customer_id  (rename)
    - cust_email    → email        (lower)
    - cust_age      → age          (cast INTEGER)
    - cust_revenue  → revenue      (cast DOUBLE, round 2)
    - cust_status   → status       (upper)
    - cust_region   → region       (upper)
    - cust_country  → country      (upper)
    - cust_visits   → visit_count  (cast INTEGER)
    - cust_last_visit → last_visit_date (to_date MM/dd/yyyy)
    - cust_signup_dt  → signup_date    (to_date MM/dd/yyyy)

    Args:
        df: Raw Bronze DataFrame

    Returns:
        Transformed Silver DataFrame
    """
    logger.info("Applying Silver transformations")
    before_count = df.count()
    logger.info(f"Row count before transformations: {before_count}")

    try:
        df = (
            df
            .withColumn("customer_id",     F.col("cust_id"))
            .withColumn("email",           F.lower(F.col("cust_email")))
            .withColumn("age",             F.col("cust_age").cast("INTEGER"))
            .withColumn("revenue",         F.round(F.col("cust_revenue").cast("DOUBLE"), 2))
            .withColumn("status",          F.upper(F.col("cust_status")))
            .withColumn("region",          F.upper(F.col("cust_region")))
            .withColumn("country",         F.upper(F.col("cust_country")))
            .withColumn("visit_count",     F.col("cust_visits").cast("INTEGER"))
            .withColumn("last_visit_date", F.to_date(F.col("cust_last_visit"), "MM/dd/yyyy"))
            .withColumn("signup_date",     F.to_date(F.col("cust_signup_dt"), "MM/dd/yyyy"))
            .select(
                "customer_id", "email", "age", "revenue", "status",
                "region", "country", "visit_count", "last_visit_date",
                "signup_date", "load_timestamp"
            )
        )

        logger.info("Transformations applied successfully")
        return df

    except Exception as e:
        logger.error(f"Transformation failed: {str(e)}")
        raise


def apply_filters(df: DataFrame) -> DataFrame:
    """
    Apply Silver filter rules from Filter_Rules sheet (layer=silver).

    Filters:
    - F001: status != 'INACTIVE'
    - F002: age IS NOT NULL
    - F003: year(signup_date) >= 2020

    Args:
        df: Transformed DataFrame

    Returns:
        Filtered DataFrame
    """
    logger.info("Applying Silver filter rules")
    before = df.count()

    df = df.filter(F.col("status") != "INACTIVE")            # F001
    df = df.filter(F.col("age").isNotNull())                  # F002
    df = df.filter(F.year(F.col("signup_date")) >= 2020)      # F003

    after = df.count()
    logger.info(f"Rows after filters: {after} (removed {before - after})")
    return df


def write_silver(df: DataFrame, config: dict) -> None:
    """
    Write Silver DataFrame to Parquet after DQ checks pass.

    Args:
        df: Filtered Silver DataFrame
        config: Pipeline configuration dictionary
    """
    silver_path = config["paths"]["silver"]
    row_count   = df.count()
    logger.info(f"Writing {row_count} rows to Silver: {silver_path}")

    try:
        df.write.mode("overwrite").parquet(silver_path)
        logger.info(f"Silver write complete: {silver_path}")
    except Exception as e:
        logger.error(f"Silver write failed: {str(e)}")
        raise


if __name__ == "__main__":
    config = load_config()
    spark  = get_spark_session()

    logger.info("Reading Bronze layer")
    df = spark.read.parquet(config["paths"]["bronze"])

    df = apply_transformations(df)
    df = apply_filters(df)

    # Run DQ checks — abort if CRITICAL fails
    dq_passed = run_dq_checks(df, layer="silver", table="silver_customers", config=config)
    if not dq_passed:
        raise RuntimeError("Silver DQ checks failed — pipeline aborted")

    write_silver(df, config)

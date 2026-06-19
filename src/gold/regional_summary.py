# src/gold/regional_summary.py
"""
Gold Layer — regional_summary:
Aggregates Silver data by region and country.
Applies Business Logic BL008-BL010 from Business_Logic sheet.
Writes to Snowflake table: regional_summary.
"""

import logging
import os
import yaml
from dotenv import load_dotenv
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session
from src.dq.dq_checks import run_dq_checks

load_dotenv()
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def load_config(config_path: str = "config/pipeline_config.yaml") -> dict:
    """Load pipeline configuration from YAML."""
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


def apply_filters(df: DataFrame) -> DataFrame:
    """
    Apply Gold filter rules for regional_summary (Filter_Rules sheet).

    Filters:
    - F006: region IS NOT NULL
    - F007: total_revenue > 0 (applied after aggregation)

    Args:
        df: Silver DataFrame

    Returns:
        Filtered DataFrame
    """
    logger.info("Applying Gold filters for regional_summary")
    before = df.count()
    df = df.filter(F.col("region").isNotNull())               # F006
    after = df.count()
    logger.info(f"Rows after filters: {after} (removed {before - after})")
    return df


def aggregate_regional_summary(df: DataFrame) -> DataFrame:
    """
    Aggregate Silver data at region/country grain.
    Applies BL008 — Total Revenue by Region.

    Args:
        df: Filtered Silver DataFrame

    Returns:
        Aggregated regional DataFrame
    """
    logger.info("Aggregating regional_summary at region/country grain")

    # BL008 — Total Revenue by Region
    df_agg = (
        df.groupBy("region", "country")
          .agg(
              F.sum("revenue").alias("total_revenue"),               # BL008
              F.countDistinct("customer_id").alias("customer_count"),
              F.sum("visit_count").alias("total_visits"),
              F.round(F.avg("revenue"), 2).alias("avg_revenue")
          )
    )

    # F007 — Only regions with positive total_revenue
    df_agg = df_agg.filter(F.col("total_revenue") > 0)

    row_count = df_agg.count()
    logger.info(f"regional_summary rows after aggregation: {row_count}")
    return df_agg


def apply_business_logic(df: DataFrame) -> DataFrame:
    """
    Apply Business Logic BL009-BL010 from Business_Logic sheet.

    BL009 — region_tier       : Top/Mid/Low based on revenue percentile
    BL010 — revenue_growth_pct: MoM growth % (requires prev_month_revenue)

    NOTE: BL010 requires a historical table with prev_month_revenue.
    If not available, revenue_growth_pct will be NULL with a warning logged.

    Args:
        df: Aggregated regional DataFrame

    Returns:
        DataFrame with business logic columns applied
    """
    logger.info("Applying Business Logic BL009-BL010")

    try:
        # BL009 — Region Performance Tier
        p75 = df.approxQuantile("total_revenue", [0.75], 0.01)[0]
        p25 = df.approxQuantile("total_revenue", [0.25], 0.01)[0]

        df = df.withColumn("region_tier",
            F.when(F.col("total_revenue") >= p75, "Top")
             .when(F.col("total_revenue") >= p25, "Mid")
             .otherwise("Low"))

        # BL010 — MoM Revenue Growth %
        # Requires prev_month_revenue from historical table
        # If not available, column is set to NULL with warning
        if "prev_month_revenue" in df.columns:
            df = df.withColumn("revenue_growth_pct",
                F.round(
                    (F.col("total_revenue") - F.col("prev_month_revenue"))
                    / F.col("prev_month_revenue") * 100, 2
                ))
        else:
            logger.warning(
                "BL010: prev_month_revenue not available — "
                "revenue_growth_pct set to NULL. "
                "Join historical table to compute this column."
            )
            df = df.withColumn("revenue_growth_pct", F.lit(None).cast("DOUBLE"))

        logger.info("Business Logic BL009-BL010 applied successfully")
        return df

    except Exception as e:
        logger.error(f"Business Logic application failed: {str(e)}")
        raise


def write_to_snowflake(df: DataFrame, config: dict) -> None:
    """
    Write regional_summary Gold DataFrame to Snowflake.
    Uses Snowflake Spark Connector. Credentials from .env.

    Args:
        df: Final Gold DataFrame
        config: Pipeline configuration dictionary
    """
    sf_options = {
        "sfURL"      : f"{os.environ.get('SF_ACCOUNT')}.snowflakecomputing.com",
        "sfUser"     : os.environ.get("SF_USER"),
        "sfPassword" : os.environ.get("SF_PASSWORD"),
        "sfDatabase" : config["target"]["database"],
        "sfSchema"   : config["target"]["schema"],
        "sfWarehouse": config["target"]["warehouse"],
        "sfRole"     : os.environ.get("SF_ROLE"),
        "dbtable"    : config["target"]["gold_table_2"]
    }

    row_count = df.count()
    logger.info(f"Writing {row_count} rows to Snowflake: {config['target']['gold_table_2']}")

    try:
        (
            df.write
            .format("net.snowflake.spark.snowflake")
            .options(**sf_options)
            .mode(config["target"]["load_mode"])
            .save()
        )
        logger.info("regional_summary written to Snowflake successfully")
    except Exception as e:
        logger.error(f"Snowflake write failed: {str(e)}")
        raise


if __name__ == "__main__":
    config = load_config()
    spark  = get_spark_session()

    logger.info("Reading Silver layer")
    df = spark.read.parquet(config["paths"]["silver"])

    df = apply_filters(df)
    df = aggregate_regional_summary(df)
    df = apply_business_logic(df)

    # Run DQ checks — abort if CRITICAL fails
    dq_passed = run_dq_checks(df, layer="gold", table="regional_summary", config=config)
    if not dq_passed:
        raise RuntimeError("regional_summary DQ checks failed — pipeline aborted")

    write_to_snowflake(df, config)

# src/gold/customer_summary.py
"""
Gold Layer — customer_summary:
Aggregates Silver data at customer grain.
Applies Business Logic BL001-BL007 from Business_Logic sheet.
Writes to Snowflake table: customer_summary.
"""

import logging
import os
import yaml
from dotenv import load_dotenv
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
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
    Apply Gold filter rules for customer_summary (Filter_Rules sheet).

    Filters:
    - F004: revenue > 0
    - F005: churn_risk_flag IS NOT NULL (applied after BL006)

    Args:
        df: Silver DataFrame

    Returns:
        Filtered DataFrame
    """
    logger.info("Applying Gold filters for customer_summary")
    before = df.count()
    df = df.filter(F.col("revenue") > 0)                     # F004
    after = df.count()
    logger.info(f"Rows after filters: {after} (removed {before - after})")
    return df


def apply_business_logic(df: DataFrame) -> DataFrame:
    """
    Apply Business Logic rules BL001-BL007 from Business_Logic sheet.
    Expressions used exactly as defined in the mapping document.

    BL001 — total_revenue    : F.sum('revenue').over(Window.partitionBy('customer_id'))
    BL002 — total_visits     : F.sum('visit_count').over(Window.partitionBy('customer_id'))
    BL003 — avg_order_value  : F.round(F.avg('revenue').over(Window.partitionBy('customer_id')), 2)
    BL004 — age_group        : Young/Mid/Senior segments
    BL005 — customer_segment : High/Mid/Low value segments
    BL006 — churn_risk_flag  : Y if last visit > 180 days ago
    BL007 — lifetime_value   : avg_order_value × total_visits × 12

    Args:
        df: Filtered Silver DataFrame

    Returns:
        DataFrame with all business logic columns applied
    """
    logger.info("Applying Business Logic BL001-BL007")
    window = Window.partitionBy("customer_id")

    try:
        # BL001 — Total Revenue per Customer
        df = df.withColumn("total_revenue",
            F.sum("revenue").over(window))

        # BL002 — Total Visits per Customer
        df = df.withColumn("total_visits",
            F.sum("visit_count").over(window))

        # BL003 — Average Order Value
        df = df.withColumn("avg_order_value",
            F.round(F.avg("revenue").over(window), 2))

        # BL004 — Customer Age Segment
        df = df.withColumn("age_group",
            F.when(F.col("age") < 30, "Young")
             .when(F.col("age") <= 60, "Mid")
             .otherwise("Senior"))

        # BL005 — Customer Value Segment
        df = df.withColumn("customer_segment",
            F.when(F.col("total_revenue") > 10000, "High")
             .when(F.col("total_revenue") >= 1000, "Mid")
             .otherwise("Low"))

        # BL006 — Churn Risk Flag
        df = df.withColumn("churn_risk_flag",
            F.when(F.datediff(F.current_date(), F.col("last_visit_date")) > 180, "Y")
             .otherwise("N"))

        # BL007 — Customer Lifetime Value (LTV)
        df = df.withColumn("lifetime_value",
            F.round(F.col("avg_order_value") * F.col("total_visits") * 12, 2))

        # signup_year derived column
        df = df.withColumn("signup_year", F.year(F.col("signup_date")))

        # F005 — apply after BL006
        df = df.filter(F.col("churn_risk_flag").isNotNull())

        logger.info("Business Logic BL001-BL007 applied successfully")
        return df

    except Exception as e:
        logger.error(f"Business Logic application failed: {str(e)}")
        raise


def aggregate_customer_summary(df: DataFrame) -> DataFrame:
    """
    Aggregate to customer grain and select final Gold columns.

    Args:
        df: DataFrame with business logic columns

    Returns:
        Final customer_summary Gold DataFrame
    """
    logger.info("Aggregating customer_summary at customer grain")

    df_gold = (
        df.groupBy("customer_id", "email", "status", "age_group",
                   "customer_segment", "churn_risk_flag", "signup_year")
          .agg(
              F.max("total_revenue").alias("total_revenue"),
              F.max("total_visits").alias("total_visits"),
              F.max("avg_order_value").alias("avg_order_value"),
              F.max("last_visit_date").alias("last_visit_date"),
              F.max("lifetime_value").alias("lifetime_value")
          )
    )

    row_count = df_gold.count()
    logger.info(f"customer_summary Gold rows: {row_count}")
    return df_gold


def write_to_snowflake(df: DataFrame, config: dict) -> None:
    """
    Write customer_summary Gold DataFrame to Snowflake.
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
        "dbtable"    : config["target"]["gold_table_1"]
    }

    row_count = df.count()
    logger.info(f"Writing {row_count} rows to Snowflake: {config['target']['gold_table_1']}")

    try:
        (
            df.write
            .format("net.snowflake.spark.snowflake")
            .options(**sf_options)
            .mode(config["target"]["load_mode"])
            .save()
        )
        logger.info("customer_summary written to Snowflake successfully")
    except Exception as e:
        logger.error(f"Snowflake write failed: {str(e)}")
        raise


if __name__ == "__main__":
    config = load_config()
    spark  = get_spark_session()

    logger.info("Reading Silver layer")
    df = spark.read.parquet(config["paths"]["silver"])

    df = apply_filters(df)
    df = apply_business_logic(df)
    df = aggregate_customer_summary(df)

    # Run DQ checks — abort if CRITICAL fails
    dq_passed = run_dq_checks(df, layer="gold", table="customer_summary", config=config)
    if not dq_passed:
        raise RuntimeError("customer_summary DQ checks failed — pipeline aborted")

    write_to_snowflake(df, config)

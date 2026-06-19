# src/utils/spark_session.py
"""
Shared SparkSession factory for the customer_pipeline project.
Configured with Snowflake Spark Connector.
"""

import logging
import yaml
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def get_spark_session(config_path: str = "config/pipeline_config.yaml") -> SparkSession:
    """
    Create and return a shared SparkSession configured with
    the Snowflake Spark Connector.

    Args:
        config_path: Path to pipeline_config.yaml

    Returns:
        Active SparkSession
    """
    with open(config_path, "r") as f:
        config = yaml.safe_load(f)

    app_name = config["project"]["name"]
    logger.info(f"Creating SparkSession: {app_name}")

    try:
        spark = (
            SparkSession.builder
            .appName(app_name)
            .config(
                "spark.jars.packages",
                "net.snowflake:spark-snowflake_2.12:2.11.0-spark_3.3,"
                "net.snowflake:snowflake-jdbc:3.13.22"
            )
            .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        logger.info("SparkSession created successfully")
        return spark

    except Exception as e:
        logger.error(f"Failed to create SparkSession: {str(e)}")
        raise

# src/bronze/ingest.py
"""
Bronze Layer: Raw ingestion from source CSV (local or S3).
No transformations — raw data as-is with audit column added.
"""

import logging
import os
import yaml
from dotenv import load_dotenv
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session

load_dotenv()
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def load_config(config_path: str = "config/pipeline_config.yaml") -> dict:
    """Load pipeline configuration from YAML."""
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


def ingest_source(spark: SparkSession, config: dict) -> DataFrame:
    """
    Read source CSV from local file system or S3.
    Infers schema automatically and logs it.

    Args:
        spark: Active SparkSession
        config: Pipeline configuration dictionary

    Returns:
        Raw DataFrame with load_timestamp audit column
    """
    source = config["source"]
    source_type = source["type"]
    source_path = source["path"]

    logger.info(f"Ingesting from source_type={source_type}, path={source_path}")

    try:
        if source_type == "local":
            df = (
                spark.read
                .format("csv")
                .option("header", source["has_header"])
                .option("inferSchema", "true")
                .load(source_path)
            )
        elif source_type == "s3":
            aws_key    = os.environ.get("AWS_ACCESS_KEY_ID")
            aws_secret = os.environ.get("AWS_SECRET_ACCESS_KEY")
            aws_region = os.environ.get("AWS_REGION", "us-east-1")

            spark.sparkContext._jsc.hadoopConfiguration().set(
                "fs.s3a.access.key", aws_key)
            spark.sparkContext._jsc.hadoopConfiguration().set(
                "fs.s3a.secret.key", aws_secret)
            spark.sparkContext._jsc.hadoopConfiguration().set(
                "fs.s3a.endpoint.region", aws_region)

            s3_path = source_path.replace("s3://", "s3a://")
            df = (
                spark.read
                .format("csv")
                .option("header", source["has_header"])
                .option("inferSchema", "true")
                .load(s3_path)
            )
        else:
            raise ValueError(f"Unsupported source_type: {source_type}")

        row_count = df.count()
        logger.info(f"Ingested {row_count} rows from source")
        logger.info("Inferred schema:")
        df.printSchema()

        # Add audit column
        df = df.withColumn("load_timestamp", F.current_timestamp())

        return df

    except Exception as e:
        logger.error(f"Ingestion failed: {str(e)}")
        raise


def write_bronze(df: DataFrame, config: dict) -> None:
    """
    Write raw DataFrame to Bronze layer as Parquet.

    Args:
        df: Raw ingested DataFrame
        config: Pipeline configuration dictionary
    """
    bronze_path = config["paths"]["bronze"]
    row_count = df.count()
    logger.info(f"Writing {row_count} rows to Bronze: {bronze_path}")

    try:
        df.write.mode("overwrite").parquet(bronze_path)
        logger.info(f"Bronze write complete: {bronze_path}")
    except Exception as e:
        logger.error(f"Bronze write failed: {str(e)}")
        raise


if __name__ == "__main__":
    config = load_config()
    spark  = get_spark_session()
    df     = ingest_source(spark, config)
    write_bronze(df, config)

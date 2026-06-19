# tests/test_dq.py
"""
Unit tests for Data Quality checks.
One test per DQ rule — tests both PASS and FAIL scenarios.
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType, DateType
)
from src.dq.dq_checks import (
    check_not_null_cust_id,
    check_not_null_cust_email,
    check_not_null_customer_id,
    check_not_null_email,
    check_format_email,
    check_range_age,
    check_range_revenue,
    check_allowed_values_status,
    check_uniqueness_customer_id,
    check_not_null_region,
    check_row_count_customer_summary,
    check_row_count_regional_summary,
    check_range_lifetime_value,
    check_range_revenue_growth_pct,
)


@pytest.fixture(scope="session")
def spark():
    """Create local SparkSession for testing."""
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("dq_tests")
        .getOrCreate()
    )


@pytest.fixture
def bronze_df(spark):
    """Sample Bronze DataFrame."""
    return spark.createDataFrame([
        ("C001", "alice@example.com"),
        ("C002", "bob@example.com"),
    ], ["cust_id", "cust_email"])


@pytest.fixture
def silver_df(spark):
    """Sample Silver DataFrame."""
    return spark.createDataFrame([
        ("C001", "alice@example.com", 28, 500.0,  "ACTIVE",   "NORTH", "US"),
        ("C002", "bob@example.com",   45, 1500.0, "ACTIVE",   "SOUTH", "UK"),
        ("C003", "carol@example.com", 55, 200.0,  "PENDING",  "EAST",  "US"),
    ], ["customer_id", "email", "age", "revenue", "status", "region", "country"])


# ── Bronze Tests ──────────────────────────────────────────────────────────────

def test_dq001_not_null_cust_id_pass(bronze_df):
    assert check_not_null_cust_id(bronze_df).passed is True


def test_dq001_not_null_cust_id_fail(spark):
    df = spark.createDataFrame([(None, "a@b.com")], ["cust_id", "cust_email"])
    assert check_not_null_cust_id(df).passed is False


def test_dq002_not_null_cust_email_pass(bronze_df):
    assert check_not_null_cust_email(bronze_df).passed is True


def test_dq002_not_null_cust_email_fail(spark):
    df = spark.createDataFrame([("C001", None)], ["cust_id", "cust_email"])
    assert check_not_null_cust_email(df).passed is False


# ── Silver Tests ──────────────────────────────────────────────────────────────

def test_dq003_not_null_customer_id_pass(silver_df):
    assert check_not_null_customer_id(silver_df).passed is True


def test_dq003_not_null_customer_id_fail(spark):
    df = spark.createDataFrame([(None, "a@b.com")], ["customer_id", "email"])
    assert check_not_null_customer_id(df).passed is False


def test_dq004_not_null_email_pass(silver_df):
    assert check_not_null_email(silver_df).passed is True


def test_dq004_not_null_email_fail(spark):
    df = spark.createDataFrame([("C001", None)], ["customer_id", "email"])
    assert check_not_null_email(df).passed is False


def test_dq005_format_email_pass(silver_df):
    assert check_format_email(silver_df).passed is True


def test_dq005_format_email_fail(spark):
    df = spark.createDataFrame([("C001", "notanemail")], ["customer_id", "email"])
    assert check_format_email(df).passed is False


def test_dq006_range_age_pass(silver_df):
    assert check_range_age(silver_df).passed is True


def test_dq006_range_age_fail(spark):
    df = spark.createDataFrame([("C001", 10)], ["customer_id", "age"])
    assert check_range_age(df).passed is False


def test_dq007_range_revenue_pass(silver_df):
    assert check_range_revenue(silver_df).passed is True


def test_dq007_range_revenue_fail(spark):
    df = spark.createDataFrame([("C001", -100.0)], ["customer_id", "revenue"])
    assert check_range_revenue(df).passed is False


def test_dq008_allowed_values_status_pass(silver_df):
    assert check_allowed_values_status(silver_df).passed is True


def test_dq008_allowed_values_status_fail(spark):
    df = spark.createDataFrame([("C001", "UNKNOWN")], ["customer_id", "status"])
    assert check_allowed_values_status(df).passed is False


def test_dq009_uniqueness_customer_id_pass(silver_df):
    assert check_uniqueness_customer_id(silver_df).passed is True


def test_dq009_uniqueness_customer_id_fail(spark):
    df = spark.createDataFrame([("C001",), ("C001",)], ["customer_id"])
    assert check_uniqueness_customer_id(df).passed is False


def test_dq010_not_null_region_pass(silver_df):
    assert check_not_null_region(silver_df).passed is True


def test_dq010_not_null_region_fail(spark):
    df = spark.createDataFrame([("C001", None)], ["customer_id", "region"])
    assert check_not_null_region(df).passed is False


# ── Gold Tests ────────────────────────────────────────────────────────────────

def test_dq013_row_count_customer_summary_pass(spark):
    df = spark.createDataFrame([("C001", 500.0)], ["customer_id", "total_revenue"])
    assert check_row_count_customer_summary(df).passed is True


def test_dq013_row_count_customer_summary_fail(spark):
    df = spark.createDataFrame([], spark.createDataFrame(
        [("X", 0.0)], ["customer_id", "total_revenue"]).schema)
    assert check_row_count_customer_summary(df).passed is False


def test_dq014_range_lifetime_value_pass(spark):
    df = spark.createDataFrame([("C001", 1200.0)], ["customer_id", "lifetime_value"])
    assert check_range_lifetime_value(df).passed is True


def test_dq014_range_lifetime_value_fail(spark):
    df = spark.createDataFrame([("C001", -50.0)], ["customer_id", "lifetime_value"])
    assert check_range_lifetime_value(df).passed is False


def test_dq016_row_count_regional_summary_pass(spark):
    df = spark.createDataFrame([("NORTH", 1000.0)], ["region", "total_revenue"])
    assert check_row_count_regional_summary(df).passed is True


def test_dq017_range_revenue_growth_pct_pass(spark):
    df = spark.createDataFrame([("NORTH", 25.0)], ["region", "revenue_growth_pct"])
    assert check_range_revenue_growth_pct(df).passed is True


def test_dq017_range_revenue_growth_pct_fail(spark):
    df = spark.createDataFrame([("NORTH", 9999.0)], ["region", "revenue_growth_pct"])
    assert check_range_revenue_growth_pct(df).passed is False

# src/dq/dq_checks.py
"""
Data Quality Framework.
Generated from DQ_Rules sheet in S2T Mapping document.
Covers Bronze, Silver, and Gold layers.
"""

import logging
from dataclasses import dataclass
from typing import List
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


@dataclass
class DQResult:
    """Result of a single DQ check."""
    check_name: str
    passed: bool
    message: str
    severity: str  # CRITICAL | WARNING


# ── Bronze Checks ─────────────────────────────────────────────────────────────

def check_not_null_cust_id(df: DataFrame) -> DQResult:
    """DQ001 — cust_id must not be null in Bronze."""
    null_count = df.filter(F.col("cust_id").isNull()).count()
    passed = null_count == 0
    return DQResult("DQ001_not_null_cust_id", passed,
                    f"cust_id null count: {null_count}", "CRITICAL")


def check_not_null_cust_email(df: DataFrame) -> DQResult:
    """DQ002 — cust_email must not be null in Bronze."""
    null_count = df.filter(F.col("cust_email").isNull()).count()
    passed = null_count == 0
    return DQResult("DQ002_not_null_cust_email", passed,
                    f"cust_email null count: {null_count}", "CRITICAL")


# ── Silver Checks ─────────────────────────────────────────────────────────────

def check_not_null_customer_id(df: DataFrame) -> DQResult:
    """DQ003 — customer_id must not be null in Silver."""
    null_count = df.filter(F.col("customer_id").isNull()).count()
    passed = null_count == 0
    return DQResult("DQ003_not_null_customer_id", passed,
                    f"customer_id null count: {null_count}", "CRITICAL")


def check_not_null_email(df: DataFrame) -> DQResult:
    """DQ004 — email must not be null in Silver."""
    null_count = df.filter(F.col("email").isNull()).count()
    passed = null_count == 0
    return DQResult("DQ004_not_null_email", passed,
                    f"email null count: {null_count}", "CRITICAL")


def check_format_email(df: DataFrame) -> DQResult:
    """DQ005 — email must match format '%@%.%'."""
    invalid = df.filter(~F.col("email").rlike(r"^[^@]+@[^@]+\.[^@]+$")).count()
    passed = invalid == 0
    return DQResult("DQ005_format_email", passed,
                    f"Invalid email formats: {invalid}", "CRITICAL")


def check_range_age(df: DataFrame) -> DQResult:
    """DQ006 — age must be between 18 and 100."""
    invalid = df.filter(
        F.col("age").isNotNull() & ((F.col("age") < 18) | (F.col("age") > 100))
    ).count()
    passed = invalid == 0
    return DQResult("DQ006_range_age", passed,
                    f"Rows with age out of range [18,100]: {invalid}", "CRITICAL")


def check_range_revenue(df: DataFrame) -> DQResult:
    """DQ007 — revenue must be >= 0."""
    invalid = df.filter(F.col("revenue") < 0).count()
    passed = invalid == 0
    return DQResult("DQ007_range_revenue", passed,
                    f"Rows with negative revenue: {invalid}", "WARNING")


def check_allowed_values_status(df: DataFrame) -> DQResult:
    """DQ008 — status must be in ACTIVE, INACTIVE, PENDING."""
    invalid = df.filter(
        ~F.col("status").isin("ACTIVE", "INACTIVE", "PENDING")
    ).count()
    passed = invalid == 0
    return DQResult("DQ008_allowed_values_status", passed,
                    f"Rows with invalid status: {invalid}", "CRITICAL")


def check_uniqueness_customer_id(df: DataFrame) -> DQResult:
    """DQ009 — customer_id must be unique in Silver."""
    total    = df.count()
    distinct = df.select("customer_id").distinct().count()
    passed   = total == distinct
    return DQResult("DQ009_uniqueness_customer_id", passed,
                    f"Total: {total}, Distinct: {distinct}, Duplicates: {total - distinct}",
                    "CRITICAL")


def check_not_null_region(df: DataFrame) -> DQResult:
    """DQ010 — region should not be null in Silver."""
    null_count = df.filter(F.col("region").isNull()).count()
    passed = null_count == 0
    return DQResult("DQ010_not_null_region", passed,
                    f"region null count: {null_count}", "WARNING")


def check_date_last_visit_date(df: DataFrame) -> DQResult:
    """DQ011 — last_visit_date must not be in the future."""
    invalid = df.filter(F.col("last_visit_date") > F.current_date()).count()
    passed = invalid == 0
    return DQResult("DQ011_date_last_visit_date", passed,
                    f"Rows with future last_visit_date: {invalid}", "WARNING")


# ── Gold: customer_summary Checks ─────────────────────────────────────────────

def check_not_null_total_revenue_summary(df: DataFrame) -> DQResult:
    """DQ012 — total_revenue should not be null in customer_summary."""
    null_count = df.filter(F.col("total_revenue").isNull()).count()
    passed = null_count == 0
    return DQResult("DQ012_not_null_total_revenue", passed,
                    f"total_revenue null count: {null_count}", "WARNING")


def check_row_count_customer_summary(df: DataFrame) -> DQResult:
    """DQ013 — customer_summary must have at least 1 row."""
    count = df.count()
    passed = count >= 1
    return DQResult("DQ013_row_count_customer_summary", passed,
                    f"Row count: {count} (minimum: 1)", "CRITICAL")


def check_range_lifetime_value(df: DataFrame) -> DQResult:
    """DQ014 — lifetime_value must be >= 0."""
    invalid = df.filter(F.col("lifetime_value") < 0).count()
    passed = invalid == 0
    return DQResult("DQ014_range_lifetime_value", passed,
                    f"Rows with negative lifetime_value: {invalid}", "WARNING")


# ── Gold: regional_summary Checks ─────────────────────────────────────────────

def check_not_null_total_revenue_regional(df: DataFrame) -> DQResult:
    """DQ015 — total_revenue should not be null in regional_summary."""
    null_count = df.filter(F.col("total_revenue").isNull()).count()
    passed = null_count == 0
    return DQResult("DQ015_not_null_total_revenue_regional", passed,
                    f"total_revenue null count: {null_count}", "WARNING")


def check_row_count_regional_summary(df: DataFrame) -> DQResult:
    """DQ016 — regional_summary must have at least 1 row."""
    count = df.count()
    passed = count >= 1
    return DQResult("DQ016_row_count_regional_summary", passed,
                    f"Row count: {count} (minimum: 1)", "CRITICAL")


def check_range_revenue_growth_pct(df: DataFrame) -> DQResult:
    """DQ017 — revenue_growth_pct must be between -100 and 1000."""
    invalid = df.filter(
        F.col("revenue_growth_pct").isNotNull() &
        ((F.col("revenue_growth_pct") < -100) | (F.col("revenue_growth_pct") > 1000))
    ).count()
    passed = invalid == 0
    return DQResult("DQ017_range_revenue_growth_pct", passed,
                    f"Rows with out-of-range revenue_growth_pct: {invalid}", "WARNING")


# ── Orchestrator ──────────────────────────────────────────────────────────────

CHECKS = {
    "bronze": {
        "bronze_customers": [
            check_not_null_cust_id,
            check_not_null_cust_email,
        ]
    },
    "silver": {
        "silver_customers": [
            check_not_null_customer_id,
            check_not_null_email,
            check_format_email,
            check_range_age,
            check_range_revenue,
            check_allowed_values_status,
            check_uniqueness_customer_id,
            check_not_null_region,
            check_date_last_visit_date,
        ]
    },
    "gold": {
        "customer_summary": [
            check_not_null_total_revenue_summary,
            check_row_count_customer_summary,
            check_range_lifetime_value,
        ],
        "regional_summary": [
            check_not_null_total_revenue_regional,
            check_row_count_regional_summary,
            check_range_revenue_growth_pct,
        ]
    }
}


def run_dq_checks(df: DataFrame, layer: str, table: str, config: dict) -> bool:
    """
    Run all DQ checks for a given layer and table.

    Args:
        df: DataFrame to validate
        layer: bronze | silver | gold
        table: target table name
        config: Pipeline configuration dictionary

    Returns:
        True if all CRITICAL checks pass, False otherwise
    """
    logger.info(f"Running DQ checks for layer={layer}, table={table}")

    checks = CHECKS.get(layer, {}).get(table, [])
    if not checks:
        logger.warning(f"No DQ checks found for layer={layer}, table={table}")
        return True

    critical_failures = []
    for check_fn in checks:
        result = check_fn(df)
        status = "✅ PASS" if result.passed else "❌ FAIL"
        msg = f"[{result.severity}] {result.check_name}: {status} — {result.message}"

        if result.passed:
            logger.info(msg)
        elif result.severity == "CRITICAL":
            logger.error(msg)
            critical_failures.append(result.check_name)
        else:
            logger.warning(msg)

    if critical_failures:
        logger.error(f"DQ FAILED — Critical checks failed: {critical_failures}")
        return False

    logger.info(f"All DQ checks passed for {layer}/{table} ✅")
    return True

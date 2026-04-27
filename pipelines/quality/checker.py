"""
Data quality validation for stg_postings using Great Expectations 0.18.x.

HOW IT WORKS
------------
1. load_batch()     — pulls today's rows from ClickHouse into a Pandas DataFrame.
2. build_validator()— creates an in-memory GE context, attaches the DataFrame,
                      and registers all expectations against it.
3. run_quality_check() — orchestrates the above and returns a CheckResult.

WHY GE?
-------
Great Expectations gives us three things a hand-rolled assert() can't:
  - A standardised vocabulary (expect_column_values_to_not_be_null, etc.)
    so expectations read like requirements, not code.
  - A structured result object that tells us WHICH rows failed and WHY, not
    just that something went wrong.
  - An expectation suite that can be versioned alongside the schema migrations.

GE CONCEPTS USED HERE
---------------------
  EphemeralDataContext — an in-memory context; no filesystem project needed.
  PandasDatasource     — wraps a DataFrame as a GE data source.
  DataFrameAsset       — a named asset inside the datasource.
  Validator            — the object you add expectations to and then validate.
  ValidationResult     — success flag + per-expectation results with statistics.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import List

import pandas as pd
from clickhouse_driver import Client

from pipelines.config import settings

logger = logging.getLogger(__name__)


@dataclass
class CheckResult:
    success: bool
    row_count: int
    run_at: datetime
    failed: List[str] = field(default_factory=list)   # human-readable failure descriptions
    passed: List[str] = field(default_factory=list)   # names of passing expectations

    def summary(self) -> str:
        status = "PASSED" if self.success else "FAILED"
        return (
            f"[{status}] {self.row_count} rows | "
            f"{len(self.passed)} passed | {len(self.failed)} failed"
        )


def load_batch(date_str: str | None = None) -> pd.DataFrame:
    """
    Load today's postings from stg_postings into a Pandas DataFrame.

    We filter by toDate(ingested_at) so re-running the check on the same day
    always looks at the same batch, not the entire historical table.
    """
    client = Client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        database=settings.clickhouse_db,
        user=settings.clickhouse_user,
        password=settings.clickhouse_password,
    )

    target_date = date_str or datetime.now(timezone.utc).strftime("%Y-%m-%d")

    rows, columns = client.execute(
        f"""
        SELECT
            id, title, company, location, source,
            salary_min, salary_max, posted_at, skills
        FROM {settings.clickhouse_db}.stg_postings
        WHERE toDate(ingested_at) = %(date)s
        """,
        {"date": target_date},
        with_column_types=True,
    )

    col_names = [c[0] for c in columns]
    df = pd.DataFrame(rows, columns=col_names)
    logger.info("Loaded %d rows from stg_postings for date %s", len(df), target_date)
    return df


def _apply_expectations(validator) -> None:
    """
    Register all expectations on *validator*.

    Keep one expectation per logical rule — don't add redundant checks.
    Each call mutates the validator's internal suite but does NOT run
    validation yet; that happens when validator.validate() is called.
    """
    # ── Schema: required columns must exist ──────────────────────────────────
    for col in ("id", "title", "company", "source", "posted_at"):
        validator.expect_column_to_exist(col)

    # ── Null checks on business-critical fields ───────────────────────────────
    # id and source are the minimal keys we need for every downstream join.
    for col in ("id", "title", "source"):
        validator.expect_column_values_to_not_be_null(col)

    # ── Referential integrity: source must be one of the known scrapers ───────
    # If a new scraper is added, add its source string here too.
    validator.expect_column_values_to_be_in_set(
        "source",
        ["hh.ru", "indeed", "linkedin"],
    )

    # ── ID uniqueness: duplicates signal a bug in deduplication logic ─────────
    validator.expect_column_values_to_be_unique("id")

    # ── Salary sanity: negative salaries are parsing bugs, not real data ──────
    # mostly_=0.95 allows up to 5 % nulls (many postings don't advertise salary).
    validator.expect_column_values_to_be_between(
        "salary_min",
        min_value=0,
        mostly=0.95,
    )

    # ── Table-level: an empty batch is always a bug ───────────────────────────
    # The ingest DAG should never produce zero postings on a weekday.
    validator.expect_table_row_count_to_be_between(min_value=1)


def run_quality_check(date_str: str | None = None) -> CheckResult:
    """
    Run all expectations against today's stg_postings batch.

    Returns a CheckResult.  The caller (dag_quality.py) decides whether to
    raise an exception or just log a warning based on result.success.
    """
    import great_expectations as gx

    df = load_batch(date_str)
    run_at = datetime.now(timezone.utc)

    # ── Build an ephemeral GE context ─────────────────────────────────────────
    # mode="ephemeral" → everything lives in memory; no great_expectations/
    # project directory needed.  Perfect for Airflow tasks.
    context = gx.get_context(mode="ephemeral")

    # ── Wire up the DataFrame as a GE data asset ──────────────────────────────
    # add_pandas()         → creates a PandasDatasource named "ch_data"
    # add_dataframe_asset  → registers "stg_postings" as an asset inside it
    # build_batch_request  → tells GE which dataframe to validate
    datasource = context.sources.add_pandas("ch_data")
    asset = datasource.add_dataframe_asset("stg_postings")
    batch_request = asset.build_batch_request(dataframe=df)

    # ── Create expectation suite and validator ────────────────────────────────
    suite_name = "stg_postings_suite"
    context.add_or_update_expectation_suite(suite_name)
    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name=suite_name,
    )

    _apply_expectations(validator)
    # Persist the suite into the ephemeral context (needed before validate()).
    validator.save_expectation_suite(discard_failed_expectations=False)

    # ── Run validation ────────────────────────────────────────────────────────
    # validate() runs every expectation and returns a ValidationResult object.
    # result.success is True only when ALL expectations pass.
    result = validator.validate()

    passed: List[str] = []
    failed: List[str] = []

    for er in result.results:
        exp_type = er.expectation_config.expectation_type
        column = er.expectation_config.kwargs.get("column", "table")
        label = f"{exp_type}({column})"

        if er.success:
            passed.append(label)
        else:
            # observed_value and partial_unexpected_list come from GE's result
            observed = er.result.get("observed_value", "?")
            failed.append(f"{label} — observed: {observed}")

    check = CheckResult(
        success=result.success,
        row_count=len(df),
        run_at=run_at,
        passed=passed,
        failed=failed,
    )
    logger.info("Quality check: %s", check.summary())
    if failed:
        for f in failed:
            logger.warning("  FAIL  %s", f)
    return check

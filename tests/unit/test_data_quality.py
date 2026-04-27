"""Data quality tests using Great Expectations (local, no backend required)."""
import json
from pathlib import Path

import pandas as pd
import pytest

try:
    import great_expectations as gx
    GE_AVAILABLE = True
except ImportError:
    GE_AVAILABLE = False

FIXTURES_DIR = Path(__file__).parent.parent / "fixtures"


@pytest.fixture
def postings_df():
    records = json.loads((FIXTURES_DIR / "sample_postings.json").read_text())
    return pd.DataFrame(records)


@pytest.mark.skipif(not GE_AVAILABLE, reason="great_expectations not installed")
def test_ge_no_null_ids(postings_df):
    from great_expectations.dataset import PandasDataset

    ds = PandasDataset(postings_df)
    result = ds.expect_column_values_to_not_be_null("id")
    assert result.success


@pytest.mark.skipif(not GE_AVAILABLE, reason="great_expectations not installed")
def test_ge_unique_ids(postings_df):
    from great_expectations.dataset import PandasDataset

    ds = PandasDataset(postings_df)
    result = ds.expect_column_values_to_be_unique("id")
    assert result.success


@pytest.mark.skipif(not GE_AVAILABLE, reason="great_expectations not installed")
def test_ge_source_values(postings_df):
    from great_expectations.dataset import PandasDataset

    ds = PandasDataset(postings_df)
    result = ds.expect_column_values_to_be_in_set(
        "source", ["hh.ru", "indeed", "fixture"]
    )
    assert result.success


@pytest.mark.skipif(not GE_AVAILABLE, reason="great_expectations not installed")
def test_ge_salary_range(postings_df):
    from great_expectations.dataset import PandasDataset

    # salary_min should be <= salary_max wherever both are present
    df = postings_df.dropna(subset=["salary_min", "salary_max"])
    ds = PandasDataset(df)
    result = ds.expect_column_pair_values_A_to_be_greater_than_or_equal_to_B(
        "salary_max", "salary_min"
    )
    assert result.success


def test_fixture_all_have_titles(postings_df):
    """Non-GE baseline: every fixture posting must have a non-empty title."""
    assert (postings_df["title"].str.strip() != "").all()


def test_fixture_skills_are_lists(postings_df):
    assert postings_df["skills"].apply(lambda x: isinstance(x, list)).all()

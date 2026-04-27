"""
Unit tests for the watermark module and the idempotency guarantee in loader.py.

No real ClickHouse connection is required — all DB calls are mocked with
pytest-mock so these tests run without Docker.

WHAT WE VERIFY
--------------
  test_get_watermark_first_run    — returns None when no watermark exists yet
  test_get_watermark_existing     — parses the stored DateTime into UTC datetime
  test_set_watermark              — calls INSERT with correct payload
  test_watermark_round_trip       — get → set → get returns the same time
  test_load_skips_existing_ids    — loader skips postings already in ClickHouse
  test_load_stamps_version        — loader sets _version on every inserted row
  test_load_uses_epoch_threshold  — epoch_threshold is derived from watermark_since
  test_load_no_postings           — empty input returns 0 without touching DB
"""
from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

# Import the modules under test at module level so mocker.patch can resolve
# them as attributes of their packages (required by unittest.mock).
import pipelines.transform.watermark  # noqa: F401
import pipelines.transform.loader    # noqa: F401

from pipelines.ingest.schema import JobPosting


# ──────────────────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────────────────

def _make_posting(**overrides) -> JobPosting:
    defaults = dict(
        id="hh_001",
        title="Data Engineer",
        company="Acme",
        location="Moscow",
        description="Build pipelines",
        posted_at=datetime(2026, 4, 27, 8, 0, tzinfo=timezone.utc),
        source="hh.ru",
    )
    defaults.update(overrides)
    return JobPosting(**defaults)


# ──────────────────────────────────────────────────────────────────────────────
# Watermark tests
# ──────────────────────────────────────────────────────────────────────────────

class TestGetWatermark:
    def test_returns_none_on_first_run(self, mocker):
        """No row in pipeline_watermarks → should return None, not raise."""
        mock_client = MagicMock()
        mock_client.execute.return_value = []  # empty result set
        mocker.patch("pipelines.transform.watermark._client", return_value=mock_client)

        from pipelines.transform.watermark import get_watermark
        result = get_watermark()

        assert result is None

    def test_returns_utc_datetime_when_watermark_exists(self, mocker):
        """Stored naive DateTime should come back with UTC tzinfo attached."""
        stored_naive = datetime(2026, 4, 26, 8, 5, 0)  # no tzinfo — as ClickHouse stores it
        mock_client = MagicMock()
        mock_client.execute.return_value = [(stored_naive,)]
        mocker.patch("pipelines.transform.watermark._client", return_value=mock_client)

        from pipelines.transform.watermark import get_watermark
        result = get_watermark()

        assert result is not None
        assert result.tzinfo == timezone.utc
        assert result.year == 2026
        assert result.hour == 8

    def test_passes_source_to_query(self, mocker):
        """The SELECT must filter by the requested source string."""
        mock_client = MagicMock()
        mock_client.execute.return_value = []
        mocker.patch("pipelines.transform.watermark._client", return_value=mock_client)

        from pipelines.transform.watermark import get_watermark
        get_watermark(source="custom_source")

        sql_arg = mock_client.execute.call_args[0][0]
        params_arg = mock_client.execute.call_args[0][1]
        assert "pipeline_watermarks" in sql_arg
        assert params_arg["source"] == "custom_source"


class TestSetWatermark:
    def test_inserts_naive_datetime(self, mocker):
        """set_watermark must strip tzinfo before inserting (ClickHouse DateTime has no tz)."""
        mock_client = MagicMock()
        mocker.patch("pipelines.transform.watermark._client", return_value=mock_client)

        from pipelines.transform.watermark import set_watermark
        ts = datetime(2026, 4, 27, 9, 0, 0, tzinfo=timezone.utc)
        set_watermark(ts, source="pipeline")

        insert_rows = mock_client.execute.call_args[0][1]
        stored_dt: datetime = insert_rows[0]["watermark"]
        assert stored_dt.tzinfo is None, "ClickHouse DateTime must be naive"
        assert stored_dt.year == 2026 and stored_dt.hour == 9

    def test_inserts_correct_source(self, mocker):
        mock_client = MagicMock()
        mocker.patch("pipelines.transform.watermark._client", return_value=mock_client)

        from pipelines.transform.watermark import set_watermark
        set_watermark(datetime(2026, 4, 27, tzinfo=timezone.utc), source="pipeline")

        insert_rows = mock_client.execute.call_args[0][1]
        assert insert_rows[0]["source"] == "pipeline"


class TestWatermarkRoundTrip:
    def test_get_after_set_returns_same_time(self, mocker):
        """
        Simulate: set_watermark(T) then get_watermark() returns T.
        Uses a side_effect list to model the sequence of DB calls.
        """
        ts = datetime(2026, 4, 27, 9, 0, 0, tzinfo=timezone.utc)
        naive = ts.replace(tzinfo=None)

        mock_client = MagicMock()
        # First execute call: INSERT (set_watermark) — returns nothing
        # Second execute call: SELECT (get_watermark) — returns stored row
        mock_client.execute.side_effect = [None, [(naive,)]]
        mocker.patch("pipelines.transform.watermark._client", return_value=mock_client)

        from pipelines.transform.watermark import set_watermark, get_watermark
        set_watermark(ts)
        result = get_watermark()

        assert result.replace(tzinfo=None) == naive


# ──────────────────────────────────────────────────────────────────────────────
# Loader idempotency tests
# ──────────────────────────────────────────────────────────────────────────────

class TestLoadToClickHouseIdempotency:

    def _mock_client(self, existing_ids: set):
        """Return a mock ClickHouse client that reports *existing_ids* as already stored."""
        mock = MagicMock()
        # execute() is called twice: once for SELECT (duplicate check), once for INSERT
        mock.execute.side_effect = [
            [(id_,) for id_ in existing_ids],  # SELECT existing ids
            None,                               # INSERT stg_postings
            None,                               # INSERT stg_skills
        ]
        return mock

    def test_skips_postings_already_in_clickhouse(self, mocker):
        """
        If a posting ID is returned by the duplicate-check SELECT,
        load_to_clickhouse must not INSERT it again.
        """
        posting = _make_posting(id="hh_already_there")
        mock = self._mock_client(existing_ids={"hh_already_there"})
        mocker.patch("pipelines.transform.loader._get_client", return_value=mock)

        from pipelines.transform.loader import load_to_clickhouse
        result = load_to_clickhouse([posting])

        assert result == 0
        # Only the SELECT should have been called — no INSERT
        assert mock.execute.call_count == 1

    def test_inserts_new_postings(self, mocker):
        """A posting ID not in the existing set must be inserted."""
        posting = _make_posting(id="hh_brand_new")
        mock = self._mock_client(existing_ids=set())
        mocker.patch("pipelines.transform.loader._get_client", return_value=mock)

        from pipelines.transform.loader import load_to_clickhouse
        result = load_to_clickhouse([posting])

        assert result == 1

    def test_stamps_version_on_every_inserted_row(self, mocker):
        """
        Every row sent to ClickHouse must include a _version key with a
        positive integer (Unix epoch seconds).
        """
        posting = _make_posting(id="hh_new_v")
        mock = self._mock_client(existing_ids=set())
        mocker.patch("pipelines.transform.loader._get_client", return_value=mock)

        from pipelines.transform.loader import load_to_clickhouse
        load_to_clickhouse([posting])

        # The INSERT call is the second execute() call
        insert_call = mock.execute.call_args_list[1]
        rows_inserted = insert_call[0][1]  # positional arg[1] is the data rows
        for row in rows_inserted:
            assert "_version" in row
            assert isinstance(row["_version"], int)
            assert row["_version"] > 0

    def test_epoch_threshold_derived_from_watermark(self, mocker):
        """
        When watermark_since is provided, the SELECT must use
        WHERE _version >= <epoch> — not a full table scan.
        """
        posting = _make_posting(id="hh_incremental")
        mock = self._mock_client(existing_ids=set())
        mocker.patch("pipelines.transform.loader._get_client", return_value=mock)

        watermark = datetime(2026, 4, 26, 8, 0, 0, tzinfo=timezone.utc)
        expected_epoch = int(watermark.timestamp())

        from pipelines.transform.loader import load_to_clickhouse
        load_to_clickhouse([posting], watermark_since=watermark)

        select_sql: str = mock.execute.call_args_list[0][0][0]
        select_params: dict = mock.execute.call_args_list[0][0][1]
        assert "_version" in select_sql
        assert select_params["epoch"] == expected_epoch

    def test_returns_zero_for_empty_input(self, mocker):
        """Empty postings list must return 0 without touching ClickHouse."""
        mock = MagicMock()
        mocker.patch("pipelines.transform.loader._get_client", return_value=mock)

        from pipelines.transform.loader import load_to_clickhouse
        result = load_to_clickhouse([])

        assert result == 0
        mock.execute.assert_not_called()

"""Offline tests: the stats window (start_date, bookmark less lookback, end_date) and the config."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from tap_eltoro import auth
from tap_eltoro.streams import StatsStream
from tap_eltoro.tap import TapElToro

NOW = datetime(2026, 11, 28, 15, 30, tzinfo=timezone.utc)
BASE = {"client_id": "id", "client_secret": "secret"}


def stats(config: dict, state: dict | None = None) -> StatsStream:
    tap = TapElToro(config={**BASE, **config}, state=state or {}, validate_config=True)
    return tap.streams["stats"]


def org_state(day: str) -> dict:
    return {
        "bookmarks": {
            "stats": {
                "partitions": [{"context": {"org_id": "o1"}, "replication_key": "date", "replication_key_value": day}]
            }
        }
    }


def test_first_sync_starts_at_start_date():
    start, end = stats({"start_date": "2024-12-18"}).stats_window({"org_id": "o1"}, now=NOW)
    assert start == datetime(2024, 12, 18, tzinfo=timezone.utc)
    assert end == NOW


def test_bookmark_less_lookback():
    s = stats({"start_date": "2024-12-18", "lookback_window_days": 14}, org_state("2026-11-26"))
    start, _ = s.stats_window({"org_id": "o1"}, now=NOW)
    assert start == datetime(2026, 11, 12, tzinfo=timezone.utc)


def test_other_org_has_no_bookmark():
    s = stats({"start_date": "2025-01-01"}, org_state("2026-11-26"))
    start, _ = s.stats_window({"org_id": "o2"}, now=NOW)
    assert start == datetime(2025, 1, 1, tzinfo=timezone.utc)


def test_end_date_is_inclusive_and_capped_at_now():
    s = stats({"start_date": "2025-01-01", "end_date": "2025-03-31"})
    assert s.stats_window({"org_id": "o1"}, now=NOW)[1] == datetime(2025, 3, 31, 23, 59, 59, tzinfo=timezone.utc)
    s = stats({"start_date": "2025-01-01", "end_date": "2026-12-31"})
    assert s.stats_window({"org_id": "o1"}, now=NOW)[1] == NOW


def test_payload_window():
    s = stats({"start_date": "2026-10-01", "end_date": "2026-10-31"})
    payload = s.prepare_request_payload({"org_id": "o1"}, None)
    assert payload["start_time"] == "2026-10-01T00:00:00Z"
    assert payload["end_time"] == "2026-10-31T23:59:59Z"
    assert payload["time_frame"] == "DAY"
    assert payload["level_of_detail"] == ["org_id", "campaign_id", "order_line_id", "creative_id"]


def test_auth_module_imports_time():
    # is_token_valid / update_access_token use time.time(); it was never imported.
    assert hasattr(auth, "time")


def test_streams():
    tap = TapElToro(config={**BASE, "start_date": "2025-01-01"}, validate_config=True)
    assert sorted(tap.streams) == ["campaigns", "creatives", "order_lines", "organizations", "stats"]
    assert tap.streams["stats"].primary_keys == ["org_id", "date", "creative_id", "order_line_id", "campaign_id"]


def test_client_credentials_required():
    with pytest.raises(Exception):  # noqa: B017, PT011
        TapElToro(config={"start_date": "2025-01-01"}, validate_config=True)

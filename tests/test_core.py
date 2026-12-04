import pytest

from azure_real_time_data_lakehouse import core


def test_keeps_latest_version_per_event_in_utc():
    records = [
        {"event_id": "e1", "event_time": "2026-01-01T10:00:00-05:00", "source": "app", "value": "old"},
        {"event_id": "e1", "event_time": "2026-01-01T16:00:00Z", "source": "app", "value": "new"},
    ]
    result = core.analyze(records)
    assert result["current_records"][0]["value"] == "new"
    assert result["deduplicated_count"] == 1


def test_naive_timestamp_is_treated_as_utc():
    row = {"event_id": "e1", "event_time": "2026-01-01T12:00:00", "source": "api"}
    assert core.analyze([row])["input_count"] == 1


@pytest.mark.parametrize("timestamp", ["yesterday", "", None])
def test_invalid_timestamp_is_rejected(timestamp):
    assert core.validate_records([{"event_id": "e1", "event_time": timestamp, "source": "api"}])


def test_missing_source_is_rejected():
    assert any("source" in error for error in core.validate_records([
        {"event_id": "e1", "event_time": "2026-01-01T00:00:00Z"}
    ]))


def test_duplicate_event_versions_are_deduplicated_not_rejected():
    rows = [
        {"event_id": "e1", "event_time": "2026-01-01T00:00:00Z", "source": "api", "version": 1},
        {"event_id": "e1", "event_time": "2026-01-01T01:00:00Z", "source": "api", "version": 2},
    ]
    result = core.analyze(rows)
    assert result["current_records"][0]["version"] == 2
    assert result["deduplicated_count"] == 1


def test_empty_input():
    assert core.analyze([])["current_records"] == []

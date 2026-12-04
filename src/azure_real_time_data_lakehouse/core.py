"""Latest-event deduplication with UTC-normalized timestamps."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


def _parse_timestamp(value: Any) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("event_time must be non-empty ISO-8601 text")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("event_time must be valid ISO-8601") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def validate_records(records: Any) -> list[str]:
    if not isinstance(records, list):
        return ["records must be a list"]
    errors: list[str] = []
    seen: set[str] = set()
    for index, row in enumerate(records):
        if not isinstance(row, dict):
            errors.append(f"record[{index}] must be an object")
            continue
        event_id = row.get("event_id")
        if not isinstance(event_id, str) or not event_id.strip():
            errors.append(f"record[{index}].event_id must be non-empty text")
        if not isinstance(row.get("source"), str) or not row["source"].strip():
            errors.append(f"record[{index}].source must be non-empty text")
        try:
            _parse_timestamp(row.get("event_time"))
        except ValueError as exc:
            errors.append(f"record[{index}].{exc}")
        if isinstance(event_id, str) and event_id.strip():
            if event_id in seen:
                errors.append(f"record[{index}].event_id is duplicated")
            seen.add(event_id)
    return errors


def analyze(records: list[dict[str, Any]]) -> dict[str, Any]:
    errors = validate_records(records)
    if errors:
        raise ValueError("; ".join(errors))
    latest: dict[str, tuple[datetime, dict[str, Any]]] = {}
    for row in records:
        timestamp = _parse_timestamp(row["event_time"])
        event_id = row["event_id"]
        prior = latest.get(event_id)
        if prior is None or timestamp > prior[0]:
            latest[event_id] = (timestamp, row)
    current = [item[1] for _, item in sorted(latest.items())]
    return {
        "current_records": current,
        "input_count": len(records),
        "deduplicated_count": len(records) - len(current),
    }

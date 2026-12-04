from __future__ import annotations
from datetime import datetime, timezone
from typing import Any

def validate_records(records: list[dict[str,Any]]) -> list[str]:
    if not isinstance(records,list): return ["records must be a list"]
    errors=[]
    for i,r in enumerate(records):
        if not isinstance(r,dict): errors.append(f"record[{i}] must be an object"); continue
        for field in ("event_id","event_time","source"):
            if not r.get(field): errors.append(f"record[{i}].{field} is required")
    return errors

def analyze(records: list[dict[str,Any]]) -> dict[str,Any]:
    latest={}; rejected=[]
    for row in records:
        if not isinstance(row,dict) or not row.get("event_id") or not row.get("event_time"):
            rejected.append(row); continue
        ts=datetime.fromisoformat(str(row["event_time"]).replace("Z","+00:00"))
        prior=latest.get(row["event_id"])
        if prior is None or ts>prior[0]: latest[row["event_id"]]=(ts,row)
    records_out=[v[1] for _,v in sorted(latest.items())]
    return {"current_records":records_out,"rejected":rejected,"deduplicated_count":len(records)-len(records_out)-len(rejected)}


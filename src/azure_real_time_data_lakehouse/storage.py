"""Azure Blob Storage writer for validated event JSONL."""
from __future__ import annotations
import hashlib
import json
from datetime import datetime, timezone
from typing import Any
from .core import validate_records


def write_events_to_blob(records: list[dict[str, Any]], container_name: str, prefix: str = "raw/events", service_client=None) -> dict[str, Any]:
    errors = validate_records(records)
    if errors:
        raise ValueError("; ".join(errors))
    if not container_name.strip():
        raise ValueError("container_name is required")
    content_settings = {"content_type": "application/x-ndjson"}
    if service_client is None:
        try:
            from azure.identity import DefaultAzureCredential
            from azure.storage.blob import BlobServiceClient, ContentSettings
        except ImportError as exc:
            raise RuntimeError("Azure publishing requires: pip install -e '.[azure]'") from exc
        import os
        account_url = os.environ.get("AZURE_STORAGE_ACCOUNT_URL")
        if not account_url:
            raise ValueError("AZURE_STORAGE_ACCOUNT_URL is required")
        service_client = BlobServiceClient(account_url, credential=DefaultAzureCredential())
        content_settings = ContentSettings(content_type="application/x-ndjson")
    container = service_client.get_container_client(container_name)
    partitions: dict[str, list[dict[str, Any]]] = {}
    for row in records:
        timestamp = datetime.fromisoformat(row["event_time"].replace("Z", "+00:00"))
        day = timestamp.astimezone(timezone.utc).date().isoformat()
        partitions.setdefault(day, []).append(row)
    written = []
    for day, rows in sorted(partitions.items()):
        body = "".join(json.dumps(row, sort_keys=True) + "\n" for row in rows).encode()
        digest = hashlib.sha256(body).hexdigest()
        name = f"{prefix.strip('/')}/event_date={day}/events-{digest[:16]}.jsonl"
        blob = container.get_blob_client(name)
        blob.upload_blob(body, overwrite=True, blob_type="BlockBlob", content_settings=content_settings)
        written.append({"container": container_name, "name": name, "records": len(rows), "sha256": digest})
    return {"objects_written": written, "record_count": len(records)}

"""FastAPI endpoints for local event validation and Azure landing-zone publishing."""
from typing import Any
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from . import core
from .storage import write_events_to_blob

app = FastAPI(
    title="Real-Time Azure Data Lakehouse & Analytics Platform",
    version="1.1.0",
    description="Event validation, deduplication and optional Azure Blob landing-zone writes.",
)

class AnalyzeRequest(BaseModel):
    records: list[dict[str, Any]]

class BlobIngestRequest(BaseModel):
    records: list[dict[str, Any]]
    container_name: str = Field(min_length=1, max_length=63)
    prefix: str = "raw/events"

@app.get("/health")
def health():
    return {"status": "ok", "service": "azure_real_time_data_lakehouse"}

@app.post("/analyze")
def analyze(payload: AnalyzeRequest):
    errors = core.validate_records(payload.records)
    if errors:
        raise HTTPException(status_code=422, detail=errors)
    try:
        return {"result": core.analyze(payload.records)}
    except (ValueError, KeyError, TypeError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

@app.post("/ingest/blob")
def ingest_blob(payload: BlobIngestRequest):
    errors = core.validate_records(payload.records)
    if errors:
        raise HTTPException(status_code=422, detail=errors)
    try:
        return write_events_to_blob(payload.records, payload.container_name, payload.prefix)
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

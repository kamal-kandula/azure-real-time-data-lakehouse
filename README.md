# Azure Real-Time Data Lakehouse

A local event consolidation core with an optional, working Azure Blob Storage landing-zone writer.

## Implemented

- Validate event IDs and ISO-8601 timestamps.
- Retain the latest version for each event ID.
- Produce UTC-day aggregation summaries.
- Write validated JSONL objects to Azure Blob Storage under date-based partitions.
- Use Azure DefaultAzureCredential and the Azure Blob SDK.
- Unit-test the storage adapter using a mocked service client.
- Expose the local event-analysis core through FastAPI.

This repository does not claim that Event Hubs, ADLS Gen2, Databricks, Data Factory, Synapse, or Cosmos DB resources have been deployed. Azure Blob publishing is implemented; live execution requires an Azure account, storage account URL, and appropriate identity permissions.

## Setup

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev,azure]"
pytest -q
```

Set AZURE_STORAGE_ACCOUNT_URL to https://YOUR_ACCOUNT.blob.core.windows.net and configure Azure credentials using az login or a managed identity.

## Upload validated events

```python
from azure_real_time_data_lakehouse.storage import write_events_to_blob

result = write_events_to_blob(
    records=[
        {"event_id": "e-1", "source": "web", "event_time": "2026-12-01T10:00:00Z"}
    ],
    container_name="events",
    prefix="raw/events",
)
print(result)
```

The writer creates event_date=YYYY-MM-DD/ paths and deterministic content-hash object names. It uses overwrite semantics for repeatable writes of identical batches.

## Run the API

```bash
uvicorn azure_real_time_data_lakehouse.api:app --reload
```

Open http://127.0.0.1:8000/docs.

## Scope

This is a batch object-storage adapter, not a deployed streaming lakehouse. Configure container access, encryption, retention, schema evolution, monitoring, and downstream processing before production use.

## License

MIT
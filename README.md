# Real-Time Azure Data Lakehouse & Analytics Platform

An Azure-oriented lakehouse reference project that lands validated events in Blob/ADLS, supports Event Hubs ingestion, transforms data through a Databricks/Spark Delta medallion pipeline, and exposes curated Parquet data for Synapse SQL and BI consumption.

## Implemented components

- **Event validation:** validates event IDs, sources, and ISO-8601 timestamps; deduplicates by latest event version.
- **Azure landing zone:** writes deterministic, date-partitioned JSONL objects to Azure Blob Storage using DefaultAzureCredential.
- **Event Hubs ingestion:** optional Azure Event Hubs consumer batches event payloads and lands them in Blob Storage.
- **Databricks / PySpark:** bronze, silver, and gold processing with Delta Lake; deduplicates event IDs and produces daily source aggregates.
- **Data Factory:** includes a pipeline JSON template for copying Event Hubs data to ADLS Gen2 in Parquet format. It requires linked services and datasets in the target Azure Data Factory workspace.
- **Synapse SQL:** includes an OPENROWSET view over the curated Parquet export; replace the placeholder storage path and configure workspace identity.
- **dbt:** includes staging and daily-volume mart models for a Synapse profile.
- **Cosmos DB:** optional checkpoint store for Event Hubs partition offsets.
- **Tableau-ready output:** the Databricks job can export the gold aggregate to Parquet for a Tableau data source. No Tableau workbook or live dashboard is included.
- **FastAPI:** exposes the local event validation and deduplication core.

## Stack

Python, Azure Event Hubs, Azure Blob Storage / ADLS Gen2, Azure Data Factory, Azure Databricks, PySpark, Delta Lake, Azure Synapse Analytics, Azure Cosmos DB, Parquet, dbt, FastAPI.

## Local setup

Requires Python 3.10+.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev,azure]"
pytest -q
```

Configure Azure Blob access:

```bash
export AZURE_STORAGE_ACCOUNT_URL="https://<storage-account>.blob.core.windows.net"
az login
```

## Run the local API

```bash
uvicorn azure_real_time_data_lakehouse.api:app --reload
```

Open http://127.0.0.1:8000/docs.

## Event Hubs ingestion

Install the Event Hubs extra and configure:

```bash
python -m pip install -e ".[azure,eventhub]"
export EVENTHUB_CONNECTION_STRING="Endpoint=sb://..."
export EVENTHUB_NAME="<event-hub-name>"
export AZURE_STORAGE_ACCOUNT_URL="https://<storage-account>.blob.core.windows.net"
export AZURE_EVENT_CONTAINER="events"
python -m azure_real_time_data_lakehouse.eventhub_ingest
```

The consumer writes event batches to date-partitioned JSONL objects. Use managed identity in deployed environments rather than long-lived connection strings.

## Databricks Delta medallion pipeline

Install a compatible Databricks runtime with PySpark and Delta Lake. Configure:

- LAKEHOUSE_RAW_PATH
- LAKEHOUSE_BRONZE_PATH
- LAKEHOUSE_SILVER_PATH
- LAKEHOUSE_GOLD_PATH
- Optional TABLEAU_EXPORT_PATH

Run databricks/bronze_silver_gold.py as a Databricks Python task. It creates bronze, silver, and gold Delta outputs and optionally exports the gold aggregate as Parquet.

## Data Factory, Synapse and dbt

- Import infra/data-factory/pipeline.json into a Data Factory pipeline and bind the Event Hubs and ADLS datasets/linked services.
- Deploy synapse/sql/analytics_views.sql after replacing the placeholder ADLS URL and configuring workspace identity.
- Install the dbt extra and configure dbt/profiles.example.yml for the Synapse workspace before running dbt seed/run workflows. (The example source expects the curated silver_events table to be registered in Synapse.)

## Cosmos DB checkpointing

Install the Cosmos extra and set COSMOS_ENDPOINT and COSMOS_KEY. The optional CosmosCheckpointStore persists partition sequence numbers and offsets. Wire it to the Event Hubs checkpoint callback for a deployment that needs an external checkpoint ledger.

## Scope and limitations

These are runnable integration components and infrastructure templates, not proof of deployed Azure resources. Live operation requires provisioned Event Hubs, Storage, Databricks, Data Factory, Synapse, and Cosmos resources plus identity/network configuration. The Data Factory JSON references named datasets that must be created in your workspace. The dbt model expects the curated source table to be registered. No Tableau workbook or production dashboard is included.

## License

MIT

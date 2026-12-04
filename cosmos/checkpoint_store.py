"""Optional Cosmos DB checkpoint store for event ingestion offsets."""
from __future__ import annotations

import os
from datetime import datetime, timezone


class CosmosCheckpointStore:
    def __init__(self):
        try:
            from azure.cosmos import CosmosClient, PartitionKey
        except ImportError as exc:
            raise RuntimeError("Cosmos checkpointing requires pip install -e '.[cosmos]'") from exc
        endpoint, key = os.environ.get("COSMOS_ENDPOINT"), os.environ.get("COSMOS_KEY")
        if not endpoint or not key:
            raise RuntimeError("Set COSMOS_ENDPOINT and COSMOS_KEY")
        client = CosmosClient(endpoint, credential=key)
        database = client.create_database_if_not_exists("lakehouse-control")
        self.container = database.create_container_if_not_exists(
            id="eventhub-checkpoints", partition_key=PartitionKey(path="/partition_id")
        )

    def save(self, partition_id: str, sequence_number: int, offset: str) -> dict:
        item = {
            "id": partition_id, "partition_id": partition_id,
            "sequence_number": int(sequence_number), "offset": str(offset),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        return self.container.upsert_item(item)

    def get(self, partition_id: str):
        rows = list(self.container.query_items(
            query="SELECT * FROM c WHERE c.id = @id",
            parameters=[{"name": "@id", "value": partition_id}],
            enable_cross_partition_query=True,
        ))
        return rows[0] if rows else None

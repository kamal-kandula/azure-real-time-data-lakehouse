"""Read Azure Event Hubs batches and land validated JSONL in Blob/ADLS."""
from __future__ import annotations

import json
import os

from .storage import write_events_to_blob
from .core import validate_records


def run_consumer() -> None:
    try:
        from azure.eventhub import EventHubConsumerClient
    except ImportError as exc:
        raise RuntimeError("Event Hubs ingestion requires pip install -e '.[eventhub]'") from exc

    connection_string = os.environ["EVENTHUB_CONNECTION_STRING"]
    eventhub_name = os.environ["EVENTHUB_NAME"]
    container_name = os.environ.get("AZURE_EVENT_CONTAINER", "events")
    batch_size = int(os.environ.get("EVENTHUB_BATCH_SIZE", "100"))
    if batch_size < 1 or batch_size > 1000:
        raise ValueError("EVENTHUB_BATCH_SIZE must be between 1 and 1000")

    def on_event_batch(partition_context, events):
        if not events:
            return
        records = [json.loads(event.body_as_str(encoding="UTF-8")) for event in events]
        errors = validate_records(records)
        if errors:
            raise ValueError("Invalid Event Hubs batch: " + "; ".join(errors))
        write_events_to_blob(records, container_name)
        # Checkpoint only after the batch has landed successfully.
        partition_context.update_checkpoint(events[-1])

    client = EventHubConsumerClient.from_connection_string(
        connection_string, consumer_group=os.environ.get("EVENTHUB_CONSUMER_GROUP", "$Default"),
        eventhub_name=eventhub_name,
    )
    try:
        client.receive_batch(
            on_event_batch=on_event_batch,
            max_batch_size=batch_size,
            max_wait_time=5,
            starting_position=os.environ.get("EVENTHUB_STARTING_POSITION", "-1"),
        )
    finally:
        client.close()


if __name__ == "__main__":
    run_consumer()

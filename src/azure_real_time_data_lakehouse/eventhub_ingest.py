"""Read Azure Event Hubs events and land validated JSONL batches in Blob/ADLS."""
from __future__ import annotations

import json
import os
from typing import Any

from .storage import write_events_to_blob


def run_consumer() -> None:
    try:
        from azure.eventhub import EventHubConsumerClient
    except ImportError as exc:
        raise RuntimeError("Event Hubs ingestion requires pip install -e '.[eventhub]'") from exc

    connection_string = os.environ["EVENTHUB_CONNECTION_STRING"]
    eventhub_name = os.environ["EVENTHUB_NAME"]
    container_name = os.environ.get("AZURE_EVENT_CONTAINER", "events")
    batch_size = int(os.environ.get("EVENTHUB_BATCH_SIZE", "100"))
    buffered: list[dict[str, Any]] = []

    def flush():
        if buffered:
            write_events_to_blob(buffered.copy(), container_name)
            buffered.clear()

    def on_event(partition_context, event):
        if event is None:
            return
        payload = json.loads(event.body_as_str(encoding="UTF-8"))
        buffered.append(payload)
        if len(buffered) >= batch_size:
            flush()
            partition_context.update_checkpoint(event)

    client = EventHubConsumerClient.from_connection_string(
        connection_string, consumer_group=os.environ.get("EVENTHUB_CONSUMER_GROUP", "$Default"),
        eventhub_name=eventhub_name,
    )
    try:
        client.receive(on_event=on_event, starting_position=os.environ.get("EVENTHUB_STARTING_POSITION", "-1"))
    finally:
        flush()
        client.close()


if __name__ == "__main__":
    run_consumer()

from azure_real_time_data_lakehouse.storage import write_events_to_blob


class FakeBlob:
    def __init__(self, name): self.name, self.data, self.kwargs = name, None, None
    def upload_blob(self, data, **kwargs): self.data, self.kwargs = data, kwargs


class FakeContainer:
    def __init__(self): self.blobs = []
    def get_blob_client(self, name):
        blob = FakeBlob(name); self.blobs.append(blob); return blob


class FakeAzure:
    def __init__(self): self.container = FakeContainer()
    def get_container_client(self, name): return self.container


def test_azure_writer_uploads_partitioned_ndjson():
    client = FakeAzure()
    result = write_events_to_blob([
        {"event_id":"e1","source":"web","event_time":"2026-12-01T10:00:00Z"}
    ], "events", service_client=client)
    assert result["record_count"] == 1
    assert len(client.container.blobs) == 1
    assert "event_date=2026-12-01" in client.container.blobs[0].name
    assert client.container.blobs[0].kwargs["overwrite"] is True

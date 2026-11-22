"""Public-API scenarios for blob storage backends."""

import pytest

from quest import InMemoryBlobStorage, LocalFileSystemBlobStorage


@pytest.fixture(params=["filesystem", "memory"], ids=["filesystem", "memory"])
def storage_factory(request, tmp_path):
    # Common-operation scenarios use fresh backend instances while preserving
    # the same filesystem root when a scenario specifically reopens storage.
    if request.param == "filesystem":
        return lambda: LocalFileSystemBlobStorage(tmp_path / "blobs")
    return InMemoryBlobStorage


def test_filesystem_storage_creates_missing_nested_directory_and_writes_blob(tmp_path):
    # Scenario BS01: opening storage at a missing nested root prepares it for use.
    root = tmp_path / "missing" / "nested" / "blobs"
    storage = LocalFileSystemBlobStorage(root)

    # Write and read through the public API to establish the newly created root works.
    storage.write_blob("welcome", {"ready": True})

    assert storage.read_blob("welcome") == {"ready": True}
    assert root.is_dir()


def test_filesystem_storage_round_trips_representative_json_values(tmp_path):
    # Scenario BS02: representative JSON-compatible values retain their value semantics.
    storage = LocalFileSystemBlobStorage(tmp_path / "json-blobs")
    value = {
        "unicode": "snowman ☃ and café",
        "nested": [[], {}, {"enabled": True, "count": 12, "ratio": 2.5, "nothing": None}],
        "empty_text": "",
    }

    # The filesystem backend encodes and decodes the value as JSON.
    storage.write_blob("json-value", value)

    assert storage.read_blob("json-value") == value


def test_blob_existence_overwrite_and_independent_keys(storage_factory):
    # Scenario BS03: both public backends distinguish missing blobs, overwrite
    # one key, and leave another key's value independent.
    storage = storage_factory()
    assert not storage.has_blob("first")

    # Establish two values, then replace only the first one.
    storage.write_blob("first", {"version": 1})
    storage.write_blob("second", ["untouched"])
    assert storage.has_blob("first")
    assert storage.has_blob("second")
    storage.write_blob("first", {"version": 2})

    assert storage.read_blob("first") == {"version": 2}
    assert storage.read_blob("second") == ["untouched"]


def test_blob_deletion_and_recreation(storage_factory):
    # Scenario BS04: deleting a present blob removes it, and its key can be reused.
    storage = storage_factory()
    storage.write_blob("replaceable", "before")

    # Remove the existing value, then write a new value under the same trusted key.
    storage.delete_blob("replaceable")
    assert not storage.has_blob("replaceable")
    storage.write_blob("replaceable", "after")

    assert storage.has_blob("replaceable")
    assert storage.read_blob("replaceable") == "after"


def test_filesystem_storage_reopens_values_with_a_fresh_instance(tmp_path):
    # Scenario BS05: a new filesystem storage object can read data written earlier.
    root = tmp_path / "reopened-blobs"
    first = LocalFileSystemBlobStorage(root)
    first.write_blob("persisted", {"items": [1, None, True]})

    # Reopen the same directory through a distinct storage instance.
    reopened = LocalFileSystemBlobStorage(root)

    assert reopened.has_blob("persisted")
    assert reopened.read_blob("persisted") == {"items": [1, None, True]}


def test_blob_values_are_independent_of_input_and_read_mutations(storage_factory):
    # Scenario BS06: mutating caller-owned or returned nested data does not
    # change the value stored by either public backend.
    storage = storage_factory()
    original = {"items": [{"labels": ["saved"]}]}

    # Store once, then mutate both the supplied object and one decoded result.
    storage.write_blob("independent", original)
    original["items"][0]["labels"].append("input mutation")
    first_read = storage.read_blob("independent")
    first_read["items"][0]["labels"].append("read mutation")

    assert storage.read_blob("independent") == {"items": [{"labels": ["saved"]}]}

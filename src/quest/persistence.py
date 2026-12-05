"""Backend-neutral history implementations and legacy manager blob storage."""
import asyncio
import copy
import json
import os
import tempfile
from pathlib import Path
from typing import Protocol, Union
from uuid import uuid4

from .core.history import History, HistoryRecord


class ListHistory[T](History[T]):
    """An ordered, keyed in-memory history. Construction performs no I/O."""

    def __init__(self):
        self._records: tuple[HistoryRecord[T], ...] = ()
        self._lock = asyncio.Lock()

    async def load(self) -> None:
        pass

    def snapshot(self) -> tuple[HistoryRecord[T], ...]:
        return copy.deepcopy(self._records)

    async def _commit(self, records: tuple[HistoryRecord[T], ...]) -> None:
        pass

    async def apply(self, *, append=(), remove=()) -> tuple[HistoryRecord[T], ...]:
        async with self._lock:
            removed = set(remove)
            added = tuple(HistoryRecord(uuid4().hex, copy.deepcopy(value)) for value in append)
            records = tuple(record for record in self._records if record.key not in removed) + added
            await self._commit(records)
            self._records = records
            return copy.deepcopy(added)

    async def clear(self) -> None:
        async with self._lock:
            await self._commit(())
            self._records = ()


# TODO: Define framework handling of persistence failures and uncertain commits,
# including cancellation during offloaded writes. Callers must stop and reload;
# error classification, suspension and recovery policy need further design.


Blob = Union[dict, list, str, int, bool, float, None]


class BlobStorage(Protocol):
    """Deprecated; removed after the WorkflowManager refactor. Use History instead."""

    def write_blob(self, key: str, blob: Blob): ...

    def read_blob(self, key: str) -> Blob: ...

    def has_blob(self, key: str) -> bool: ...

    def delete_blob(self, key: str): ...


class PersistentHistory[T](ListHistory[T]):
    """Deprecated; removed after the WorkflowManager refactor.

    Use ListHistory, FileSystemHistory, or quest.extras.sql.SQLHistory instead.
    Stores one keyed JSON-compatible document in a BlobStorage.
    Atomicity depends on the storage's single-blob replacement guarantee. The
    filesystem implementation below provides it. Existing manager factories can
    continue sharing their blob storage without changing manager lifecycle.
    """

    def __init__(self, namespace: str, storage: BlobStorage):
        super().__init__()
        self._namespace = namespace
        self._storage = storage

    async def load(self) -> None:
        def read_records():
            if not self._storage.has_blob(self._namespace):
                return ()
            document = self._storage.read_blob(self._namespace)
            return tuple(HistoryRecord(item['key'], item['value']) for item in document)

        async with self._lock:
            self._records = await asyncio.to_thread(read_records)

    async def _commit(self, records):
        document = [{'key': record.key, 'value': record.value} for record in records]
        await asyncio.to_thread(self._storage.write_blob, self._namespace, document)


def _write_atomic_json(destination: Path, document: object) -> None:
    """Replace a JSON file durably, cleaning up any unfinished temporary file."""
    root = destination.parent
    root.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(dir=root, prefix='.quest-')
    try:
        with os.fdopen(fd, 'w') as stream:
            json.dump(document, stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, destination)
        directory = os.open(root, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


class FileSystemHistory[T](ListHistory[T]):
    """Cached JSON history; one atomically replaced file per namespace.

    Construction performs no I/O. Load and commits offload filesystem I/O.
    """

    def __init__(self, namespace: str, root_folder: Path):
        super().__init__()
        # Treat namespaces as opaque, not paths; retain the legacy file format.
        self._file = Path(root_folder) / (namespace.encode('utf-8').hex() + '.json')

    async def load(self) -> None:
        def read_records():
            if not self._file.exists():
                return ()
            document = json.loads(self._file.read_text())
            return tuple(HistoryRecord(item['key'], item['value']) for item in document)

        async with self._lock:
            self._records = await asyncio.to_thread(read_records)

    async def _commit(self, records):
        document = [{'key': record.key, 'value': record.value} for record in records]
        await asyncio.to_thread(_write_atomic_json, self._file, document)


class LocalFileSystemBlobStorage(BlobStorage):
    """Deprecated; removed after the WorkflowManager refactor. Use FileSystemHistory."""

    def __init__(self, root_folder: Path):
        self._root = Path(root_folder)

    def _get_file(self, key: str) -> Path:
        # Treat namespaces as opaque, not paths.
        return self._root / (key.encode('utf-8').hex() + '.json')

    def write_blob(self, key: str, blob: Blob):
        _write_atomic_json(self._get_file(key), blob)

    def read_blob(self, key: str) -> Blob:
        return json.loads(self._get_file(key).read_text())

    def has_blob(self, key: str) -> bool:
        return self._get_file(key).exists()

    def delete_blob(self, key: str):
        self._get_file(key).unlink()


class InMemoryBlobStorage(BlobStorage):
    """Deprecated; removed after the WorkflowManager refactor. Use ListHistory."""

    def __init__(self):
        self._data = {}

    def write_blob(self, key: str, blob: Blob):
        self._data[key] = copy.deepcopy(blob)

    def read_blob(self, key: str) -> Blob:
        return copy.deepcopy(self._data[key])

    def has_blob(self, key: str) -> bool:
        return key in self._data

    def delete_blob(self, key: str):
        del self._data[key]

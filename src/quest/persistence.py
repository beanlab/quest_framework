"""Backend-neutral history and key/value storage implementations."""
import asyncio
import copy
import json
import os
import tempfile
from pathlib import Path
from typing import Protocol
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


def _write_atomic_json_to_file(destination: Path, document: object) -> None:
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
        await asyncio.to_thread(_write_atomic_json_to_file, self._file, document)


type JSONValue = dict[str, JSONValue] | list[JSONValue] | tuple[JSONValue, ...] | str | int | float | bool | None


class KeyValueStore(Protocol):
    """Async storage with atomic per-key mutations and snapshot enumeration.

    Keys are strings, treated as opaque identifiers rather than paths. Values
    are JSON-compatible: string-keyed dictionaries, lists, strings, integers,
    finite floats, booleans, and None, nested without cycles. Callers serialize
    application-specific types before storing them; stores do not serialize
    arbitrary Python objects. These supported types are the same for all
    backends, including memory stores.

    Operations serialize concurrent access through the same instance. Callers
    must ensure exclusive ownership across instances/processes; no distributed
    coordination is promised. Construction performs no storage I/O, and callers
    need not explicitly load the store before using it.

    Successful mutations are committed before returning (memory stores retain
    them only in memory). Storage errors propagate; a failed or cancelled call
    does not guarantee that its mutation was rolled back. Callers must not treat
    such a call as a successful persistence boundary.
    """

    async def put(self, key: str, value: JSONValue) -> None:
        """Atomically insert or replace a key's value, returning after commit.

        Later mutation of the supplied value must not change the stored value.
        """
        ...

    async def remove(self, key: str) -> None:
        """Delete a key, returning after commit; an absent key is harmless.

        Repeating deletion is safe, including when retrying interrupted cleanup.
        """
        ...

    async def has_key(self, key: str) -> bool:
        """Return whether a key exists, including all previously committed writes.

        Perform any required loading internally. This check does not reserve the
        key; callers must serialize check-then-write sequences themselves.
        """
        ...

    async def items(self) -> list[tuple[str, JSONValue]]:
        """Return a detached snapshot of all key/value pairs; order is unspecified.

        Include all writes committed before this call. Later store changes must
        not alter the snapshot, and modifying returned values must not change
        storage. Enumeration performs any required loading itself.
        """
        ...


class InMemoryKeyValueStore(KeyValueStore):
    """Instance-owned, detached JSON-compatible values; no persistent storage."""

    def __init__(self):
        self._data: dict[str, JSONValue] = {}
        self._lock = asyncio.Lock()

    async def put(self, key: str, value: JSONValue) -> None:
        async with self._lock:
            self._data[key] = copy.deepcopy(value)

    async def remove(self, key: str) -> None:
        async with self._lock:
            self._data.pop(key, None)

    async def has_key(self, key: str) -> bool:
        async with self._lock:
            return key in self._data

    async def items(self) -> list[tuple[str, JSONValue]]:
        async with self._lock:
            return copy.deepcopy(list(self._data.items()))


class FileSystemKeyValueStore(KeyValueStore):
    """One atomically replaced JSON file per key in a store-owned directory.

    Construction performs no I/O; all operations offload filesystem access.
    The root must not be shared with histories or other stores. A fresh instance
    can read or remove existing keys without an explicit load operation.
    """

    def __init__(self, root_folder: Path):
        self._root = Path(root_folder)
        self._lock = asyncio.Lock()

    def _file(self, key: str) -> Path:
        return self._root / (key.encode('utf-8').hex() + '.json')

    async def _run_io(self, operation, *args):
        async with self._lock:
            pending = asyncio.create_task(asyncio.to_thread(operation, *args))
            cancellation = None
            # Cancellation cannot stop a worker thread. Keep the lock until it
            # finishes so a subsequent operation cannot race an unfinished write.
            while not pending.done():
                try:
                    await asyncio.shield(pending)
                except asyncio.CancelledError as error:
                    cancellation = error
                except Exception:
                    break
            if cancellation is not None:
                # Observe any worker failure even when cancellation takes priority.
                if not pending.cancelled():
                    pending.exception()
                raise cancellation
            return pending.result()

    async def put(self, key: str, value: JSONValue) -> None:
        await self._run_io(_write_atomic_json_to_file, self._file(key), copy.deepcopy(value))

    async def remove(self, key: str) -> None:
        def delete():
            try:
                self._file(key).unlink()
            except FileNotFoundError:
                pass
            # Sync even an already-absent key so retrying a failed directory
            # sync completes the original deletion's durability boundary.
            try:
                directory = os.open(self._root, os.O_RDONLY)
            except FileNotFoundError:
                return
            try:
                os.fsync(directory)
            finally:
                os.close(directory)

        await self._run_io(delete)

    async def has_key(self, key: str) -> bool:
        return await self._run_io(self._file(key).exists)

    async def items(self) -> list[tuple[str, JSONValue]]:
        def read_items():
            try:
                files = list(self._root.iterdir())
            except FileNotFoundError:
                return []
            return [
                (bytes.fromhex(file.name[:-5]).decode('utf-8'), json.loads(file.read_text()))
                for file in files if file.name.endswith('.json')
            ]

        return await self._run_io(read_items)

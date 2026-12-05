"""Small shared async helpers for Quest's public-API tests."""

import asyncio

from quest import InMemoryKeyValueStore, ListHistory, NoOpSerializer, WorkflowManager


_manager_histories = {}


class MemoryHistories:
    """Retain official ListHistory instances across in-process manager rebuilds."""

    def __init__(self):
        self._histories = {}

    def __call__(self, workflow_id):
        return self._histories.setdefault(workflow_id, ListHistory())


def in_memory_manager(storage, namespace, workflows, histories=None):
    """Build a current-API manager with official in-memory persistence."""
    if storage is None:
        storage = InMemoryKeyValueStore()
    if histories is None:
        histories = _manager_histories.setdefault((storage, namespace), MemoryHistories())

    def create_workflow(workflow_type):
        return workflows[workflow_type]

    return WorkflowManager(create_workflow, histories, storage, NoOpSerializer())


class Gate:
    """A test-host checkpoint for deterministic interruption and release."""

    def __init__(self):
        self.reached = asyncio.Event()
        self.release = asyncio.Event()

    async def wait(self):
        self.reached.set()
        await self.release.wait()


async def wait_for(event, timeout=2):
    """Wait for a test coordination event with a bounded timeout."""
    await asyncio.wait_for(event.wait(), timeout=timeout)


async def wait_for_gate(gate, timeout=2):
    """Wait until a test-host checkpoint has been reached."""
    await wait_for(gate.reached, timeout=timeout)


async def next_snapshot(stream, deadline=None, *, timeout=2):
    """Read one real stream snapshot, bounded by a relative or shared deadline."""
    loop = asyncio.get_running_loop()
    if deadline is None:
        deadline = loop.time() + timeout
    remaining = deadline - loop.time()
    if remaining <= 0:
        raise asyncio.TimeoutError("Timed out waiting for resource snapshot")
    return await asyncio.wait_for(anext(stream), timeout=remaining)


async def snapshot_matching(stream, predicate, timeout=2):
    """Consume coalescing snapshots until a predicate matches."""
    deadline = asyncio.get_running_loop().time() + timeout
    last_snapshot = None
    while True:
        try:
            last_snapshot = await next_snapshot(stream, deadline)
        except asyncio.TimeoutError as error:
            raise asyncio.TimeoutError(
                f"No matching resource snapshot before timeout; last snapshot: {last_snapshot!r}"
            ) from error
        if predicate(last_snapshot):
            return last_snapshot

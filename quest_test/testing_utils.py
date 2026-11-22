"""Small shared async helpers for Quest's public-API tests."""

import asyncio

from quest import InMemoryBlobStorage, NoOpSerializer, PersistentHistory, WorkflowManager


def in_memory_manager(storage, namespace, workflows):
    """Build a manager whose history factory shares the supplied memory store."""
    if storage is None:
        storage = InMemoryBlobStorage()

    def create_history(workflow_id):
        return PersistentHistory(workflow_id, storage)

    def create_workflow(workflow_type):
        return workflows[workflow_type]

    return WorkflowManager(namespace, storage, create_history, create_workflow, NoOpSerializer())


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
    """Consume coalescing current-view snapshots until a predicate matches.

    The timeout covers the entire search, not each individual stream read.
    """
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

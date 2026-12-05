"""Public-API recovery scenarios for PersistentHistory."""

import asyncio

import pytest

from quest import InMemoryBlobStorage, LocalFileSystemBlobStorage, PersistentHistory, Workflow, step
from testing_utils import Gate, wait_for_gate


@pytest.mark.asyncio
async def test_persistent_history_reopens_completed_progress_for_replay():
    # Scenario PH01: record a completed step, create a fresh history instance
    # over the same backend, and replay it before continuing the workflow.
    storage = InMemoryBlobStorage()
    effects, observed = [], []
    gate = Gate()

    @step
    async def record(value):
        effects.append(value)
        return value * 2

    @step
    async def finish(value):
        effects.append("finish")
        return value + 1

    async def workflow():
        first = await record(20)
        observed.append(first)
        await gate.wait()
        observed.append(await finish(first))

    def new_history():
        return PersistentHistory("ph01-progress", storage)

    # The first run completes and records its first step, then is suspended.
    async with Workflow("ph01-progress", workflow, storage=new_history()):
        await wait_for_gate(gate)
    assert effects == [20]

    # A new history loads persisted progress; replay supplies the first result
    # without re-running its effect, then the fresh run continues to completion.
    gate = Gate()
    gate.release.set()
    async with Workflow("ph01-progress", workflow, storage=new_history()) as resumed:
        await asyncio.wait_for(resumed, timeout=3)

    assert observed == [40, 40, 41]
    assert effects == [20, "finish"]


@pytest.mark.asyncio
async def test_persistent_history_accumulates_progress_across_reopens():
    # Scenario PH02: each reconstruction completes one more step before
    # suspension; the final reconstruction replays the accumulated prefix.
    storage = InMemoryBlobStorage()
    effects, reconstructed = [], []
    gates = {1: Gate(), 2: Gate()}

    @step
    async def record(number):
        effects.append(number)
        return number

    async def workflow():
        reconstructed.append("start")
        values = [await record(1)]
        await gates[1].wait()
        values.append(await record(2))
        await gates[2].wait()
        values.append(await record(3))
        assert values == [1, 2, 3]

    def new_history():
        return PersistentHistory("ph02-progress", storage)

    # First attempt records only the first result before suspension.
    async with Workflow("ph02-progress", workflow, storage=new_history()):
        await wait_for_gate(gates[1])

    # Second attempt loads the prefix, adds the second result, and suspends again.
    gates = {1: Gate(), 2: Gate()}
    gates[1].release.set()
    async with Workflow("ph02-progress", workflow, storage=new_history()):
        await wait_for_gate(gates[2])

    # Third fresh history replays both completed outcomes and records the last.
    gates = {1: Gate(), 2: Gate()}
    gates[1].release.set()
    gates[2].release.set()
    async with Workflow("ph02-progress", workflow, storage=new_history()) as resumed:
        await asyncio.wait_for(resumed, timeout=3)

    assert effects == [1, 2, 3]
    assert reconstructed == ["start", "start", "start"]


@pytest.mark.asyncio
async def test_persistent_history_namespaces_are_isolated_in_shared_storage():
    # Scenario PH03: two workflows interleave progress in one backend. Fresh
    # histories reopen each namespace independently without cross-contamination.
    storage = InMemoryBlobStorage()
    effects = []
    gates = {"left": Gate(), "right": Gate()}

    @step
    async def record(side, value):
        effects.append((side, value))
        return side, value

    def make_workflow(side):
        async def workflow():
            assert await record(side, 1) == (side, 1)
            await gates[side].wait()
            assert await record(side, 2) == (side, 2)
        return workflow

    def new_history(side):
        return PersistentHistory(f"ph03-{side}", storage)

    # Interleave the histories: each records its first step before either is resumed.
    async with Workflow("ph03-left", make_workflow("left"), storage=new_history("left")):
        await wait_for_gate(gates["left"])
    async with Workflow("ph03-right", make_workflow("right"), storage=new_history("right")):
        await wait_for_gate(gates["right"])

    # Reopen right first and finish it, then independently replay and finish left.
    gates = {"left": Gate(), "right": Gate()}
    gates["left"].release.set()
    gates["right"].release.set()
    async with Workflow("ph03-right", make_workflow("right"), storage=new_history("right")) as right:
        await asyncio.wait_for(right, timeout=3)
    async with Workflow("ph03-left", make_workflow("left"), storage=new_history("left")) as left:
        await asyncio.wait_for(left, timeout=3)

    assert effects == [("left", 1), ("right", 1), ("right", 2), ("left", 2)]


@pytest.mark.asyncio
async def test_persistent_history_filesystem_replays_json_values_and_exception(tmp_path):
    # Scenario PH06: real filesystem history JSON round-trips a representative
    # JSON-compatible result and reconstructable exception through public replay.
    effects, observed, handled = [], [], []
    gate = Gate()

    @step
    async def payload():
        effects.append("payload")
        return {"items": ["snowman ☃", 3, None, {"ok": True}], "empty": []}

    @step
    async def fail():
        effects.append("failure")
        raise ValueError("recorded", 23)

    async def workflow():
        observed.append(await payload())
        try:
            await fail()
        except ValueError as error:
            handled.append((type(error), error.args))
        await gate.wait()

    def new_history():
        # A fresh storage/history instance reads JSON written by the prior run.
        return PersistentHistory("ph06-json", LocalFileSystemBlobStorage(tmp_path))

    # Record both step outcomes, then suspend with the completed history intact.
    async with Workflow("ph06-json", workflow, storage=new_history()):
        await wait_for_gate(gate)

    # Reopen from disk. Both the successful value and exception are replayed;
    # only ordinary workflow handling runs again, not either step body.
    gate = Gate()
    gate.release.set()
    async with Workflow("ph06-json", workflow, storage=new_history()) as resumed:
        await asyncio.wait_for(resumed, timeout=3)

    expected = {"items": ["snowman ☃", 3, None, {"ok": True}], "empty": []}
    assert observed == [expected, expected]
    assert handled == [(ValueError, ("recorded", 23)), (ValueError, ("recorded", 23))]
    assert effects == ["payload", "failure"]


@pytest.mark.asyncio
async def test_filesystem_write_failure_suspends_workflow(tmp_path, monkeypatch):
    # Scenario: a filesystem error while recording an external action suspends
    # the workflow, as observed through its public task handle.
    import os
    from pathlib import Path

    from quest import Action, FileSystemHistory

    namespace = "write-failure-suspends-workflow"
    destination = tmp_path / (namespace.encode("utf-8").hex() + ".json")
    armed = False
    failures = []
    failure = OSError("injected history replacement failure")
    real_replace = os.replace

    def failing_replace(source, target, *args, **kwargs):
        if armed and Path(target) == destination:
            failures.append(failure)
            raise failure
        return real_replace(source, target, *args, **kwargs)

    monkeypatch.setattr(os, "replace", failing_replace)
    ready = asyncio.Event()
    wait_forever = asyncio.Event()

    async def accept_input():
        pass

    async def workflow():
        async with Action("actor", "submit", accept_input):
            ready.set()
            await wait_forever.wait()

    invocation = None
    try:
        async with Workflow(namespace, workflow, storage=FileSystemHistory(namespace, tmp_path)) as running:
            workflow_handle = running.task
            await asyncio.wait_for(ready.wait(), timeout=3)

            # Fail only the external request's history commit; setup is complete
            # and the workflow is waiting inside the public Action scope.
            armed = True
            invocation = running.invoke_action("actor", "submit")
            done, _ = await asyncio.wait({workflow_handle}, timeout=3)

            assert failures, "external action did not exercise the filesystem fault"
            assert workflow_handle in done, "filesystem failure left the workflow running"
            with pytest.raises(asyncio.CancelledError):
                await workflow_handle
    finally:
        armed = False
        if invocation is not None:
            await asyncio.gather(invocation, return_exceptions=True)

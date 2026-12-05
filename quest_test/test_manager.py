"""WorkflowManager routing and persistence/recovery scenarios."""

import asyncio
import json
import subprocess
import sys
import tempfile
import textwrap

import pytest

from quest import Action, FileSystemHistory, FileSystemKeyValueStore, InMemoryKeyValueStore, ListHistory, NoOpSerializer, State, WorkflowManager
from testing_utils import MemoryHistories, snapshot_matching

TIMEOUT = 4


def make_manager(kv, histories, workflows):
    return WorkflowManager(lambda kind: workflows[kind], histories, kv, NoOpSerializer())


@pytest.mark.asyncio
async def test_manager_starts_types_with_arguments_and_routes_actions():
    # Scenario MA01: distinct workflow IDs receive their own arguments, exposed
    # resource snapshots, and externally routed action invocations.
    kv, histories = InMemoryKeyValueStore(), MemoryHistories()
    release = {name: asyncio.Event() for name in ("one", "two")}
    received = []

    async def identify(value):
        return value

    async def run(label, argument):
        received.append((label, argument))
        async with State(None, "label", label), Action(None, "identify", identify):
            await release[label].wait()

    async def first(argument):
        await run("one", argument)

    async def second(argument):
        await run("two", argument)

    async with make_manager(kv, histories, {"first": first, "second": second}) as mgr:
        await mgr.start_workflow("one", "first", "first-arg")
        await mgr.start_workflow("two", "second", "second-arg")
        async with mgr.resource_stream("one", [None]) as stream:
            one = await snapshot_matching(stream, lambda view: (None, "identify") in view.actions)
        async with mgr.resource_stream("two", [None]) as stream:
            two = await snapshot_matching(stream, lambda view: (None, "identify") in view.actions)
        assert one.state == [(None, "label", "one")]
        assert two.state == [(None, "label", "two")]
        assert received == [("one", "first-arg"), ("two", "second-arg")]
        assert await asyncio.wait_for(mgr.invoke_action("one", None, "identify", 1), TIMEOUT) == 1
        assert await asyncio.wait_for(mgr.invoke_action("two", None, "identify", 2), TIMEOUT) == 2
        release["one"].set()
        release["two"].set()


@pytest.mark.asyncio
async def test_manager_rejects_active_duplicate_without_disturbing_original():
    # Scenario MA02: a host gate keeps the first ID active while a duplicate
    # registration is rejected; the original remains able to execute normally.
    from testing_utils import Gate, wait_for_gate

    kv, histories, gate = InMemoryKeyValueStore(), MemoryHistories(), Gate()
    executions = []

    async def flow(value):
        executions.append(value)
        await gate.wait()

    async with make_manager(kv, histories, {"flow": flow}) as mgr:
        await mgr.start_workflow("same", "flow", "original")
        await wait_for_gate(gate)
        with pytest.raises(ValueError, match="already in use"):
            await mgr.start_workflow("same", "flow", "replacement")
        assert executions == ["original"]
        gate.release.set()
    assert executions == ["original"]


@pytest.mark.asyncio
async def test_manager_suspension_restarts_with_fresh_factories_and_history():
    # Scenario MA03: manager shutdown suspends unfinished work; a fresh manager
    # reuses official memory KV and retained ListHistory, reconstructing arguments.
    from quest import step
    from testing_utils import Gate, wait_for_gate

    kv, histories, gate = InMemoryKeyValueStore(), MemoryHistories(), Gate()
    effects, reconstructed = [], []

    @step
    async def record(value):
        effects.append(value)
        return value

    async def flow(value, *, suffix):
        reconstructed.append((value, suffix))
        await record(value + suffix)
        await gate.wait()

    async with make_manager(kv, histories, {"flow": flow}) as mgr:
        await mgr.start_workflow("unfinished", "flow", "payload", suffix="!")
        await wait_for_gate(gate)
    gate = Gate()
    async with make_manager(kv, histories, {"flow": flow}) as mgr:
        await wait_for_gate(gate)
        gate.release.set()
        deadline = asyncio.get_running_loop().time() + TIMEOUT
        while mgr.has_workflow("unfinished"):
            assert asyncio.get_running_loop().time() < deadline, "terminal cleanup did not finish"
            await asyncio.sleep(0)
    assert effects == ["payload!"]
    assert reconstructed == [("payload", "!"), ("payload", "!")]
    deadline = asyncio.get_running_loop().time() + TIMEOUT
    while await kv.has_key("unfinished"):
        assert asyncio.get_running_loop().time() < deadline, "terminal cleanup did not retire registration"
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_manager_namespaces_isolate_workflow_registrations():
    # Scenario MA04: two application namespaces use independent official stores
    # while one fails; the other workflow continues and communicates via its queue.
    left_kv, right_kv = InMemoryKeyValueStore(), InMemoryKeyValueStore()
    left_histories, right_histories = MemoryHistories(), MemoryHistories()
    outcome = asyncio.Queue()

    async def bad():
        raise ValueError("author-owned failure")

    async def good():
        await outcome.put("still running")
        await asyncio.Event().wait()

    async with make_manager(left_kv, left_histories, {"bad": bad}) as left:
        async with make_manager(right_kv, right_histories, {"good": good}) as right:
            await left.start_workflow("shared-id", "bad")
            await right.start_workflow("shared-id", "good")
            assert await asyncio.wait_for(outcome.get(), TIMEOUT) == "still running"
            async def left_cleaned_up():
                while left.has_workflow("shared-id"):
                    await asyncio.sleep(0)
            await asyncio.wait_for(left_cleaned_up(), TIMEOUT)
            assert not await left_kv.has_key("shared-id")
            assert left_histories("shared-id").snapshot() == ()
            assert right.has_workflow("shared-id")
            assert await right_kv.has_key("shared-id")
            await right.cancel_workflow("shared-id")


@pytest.mark.asyncio
async def test_manager_discovers_unfinished_workflow_after_abrupt_process_exit(tmp_path):
    # Scenario MA13: terminate a process after a completed step and before queue
    # input; a fresh filesystem-backed manager must discover and resume the workflow.
    worker = textwrap.dedent(r'''
        import asyncio, json, sys
        from pathlib import Path
        from quest import FileSystemHistory, FileSystemKeyValueStore, NoOpSerializer, Queue, WorkflowManager, step
        root = Path(sys.argv[1]); phase = sys.argv[2]
        witness = root / "effect.json"
        @step
        async def mark():
            with witness.open("a") as marker: marker.write("seen\n")
            return "marked"
        async def flow():
            await mark()
            inbox = Queue(None, "inbox")
            async with inbox:
                if phase == "start": print("READY", flush=True)
                return await inbox.get()
        def histories(wid): return FileSystemHistory(wid, root / "history")
        async def main():
            mgr = WorkflowManager(lambda _: flow, histories, FileSystemKeyValueStore(root / "kv"), NoOpSerializer())
            async with mgr:
                if phase == "start":
                    await mgr.start_workflow("durable", "flow")
                    await asyncio.Event().wait()
                else:
                    async with mgr.resource_stream("durable", [None]) as stream:
                        while True:
                            view = await asyncio.wait_for(anext(stream), 4)
                            if (None, "inbox.put") in view.actions: break
                    print(json.dumps({"routed": True, "witness_count": len(witness.read_text().splitlines())}), flush=True)
        asyncio.run(main())
    ''')
    with tempfile.TemporaryFile(mode="w+t") as stderr:
        first = subprocess.Popen([sys.executable, "-c", worker, str(tmp_path), "start"], stdout=subprocess.PIPE, stderr=stderr, text=True)
        try:
            ready = await asyncio.wait_for(asyncio.to_thread(first.stdout.readline), TIMEOUT)
            assert ready == "READY\n"
            assert (tmp_path / "effect.json").read_text().splitlines() == ["seen"]
        finally:
            if first.poll() is None:
                first.terminate()
                await asyncio.to_thread(first.wait, TIMEOUT)
    second = subprocess.Popen([sys.executable, "-c", worker, str(tmp_path), "resume"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        stdout, error = await asyncio.wait_for(asyncio.to_thread(second.communicate, timeout=TIMEOUT), TIMEOUT + 1)
        assert second.returncode == 0, error
        assert json.loads(stdout) == {"routed": True, "witness_count": 1}
    finally:
        if second.poll() is None:
            second.terminate()
            await asyncio.to_thread(second.wait, TIMEOUT)

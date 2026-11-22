import asyncio
import json
import subprocess
import sys
import tempfile
import textwrap

import pytest

from quest import Action, InMemoryBlobStorage, State
from testing_utils import in_memory_manager, snapshot_matching


TIMEOUT = 4


def manager_factory(storage, namespace, workflows):
    return in_memory_manager(storage, namespace, workflows)


@pytest.fixture
def memory_storage():
    return InMemoryBlobStorage()


@pytest.mark.asyncio
async def test_manager_starts_types_with_arguments_and_routes_streams_and_actions(memory_storage):
    # Scenario MA01: two workflow types receive distinct IDs and arguments.
    # Their public snapshots and routed actions identify the intended run.
    finished = {"one": asyncio.Event(), "two": asyncio.Event()}
    received_args = []

    async def identify(value):
        return value

    async def run(label):
        async with State(None, "label", label):
            async with Action(None, "identify", identify):
                await finished[label].wait()
        return label

    async def first(label):
        received_args.append(("one", label))
        return await run("one")

    async def second(label):
        received_args.append(("two", label))
        return await run("two")

    async with manager_factory(memory_storage, "routing", {"first": first, "second": second}) as manager:
        await manager.start_workflow("first", "one", "first-arg")
        await manager.start_workflow("second", "two", "second-arg")
        async with manager.resource_stream("one", [None]) as one_stream:
            one_view = await snapshot_matching(one_stream, lambda view: (None, "identify") in view.actions)
        async with manager.resource_stream("two", [None]) as two_stream:
            two_view = await snapshot_matching(two_stream, lambda view: (None, "identify") in view.actions)
        assert one_view.state == [(None, "label", "one")]
        assert two_view.state == [(None, "label", "two")]
        assert received_args == [("one", "first-arg"), ("two", "second-arg")]
        # A missing route is rejected while both known workflows remain active.
        with pytest.raises(KeyError):
            await manager.invoke_action("unknown", "identify", None, None, "unused")
        # Route the same externally exposed callable through the manager for each ID.
        for workflow_id, value in (("one", "one-result"), ("two", "two-result")):
            result = await asyncio.wait_for(
                manager.invoke_action(workflow_id, None, "identify", value), TIMEOUT
            )
            assert result == value
        # Let each workflow terminate even if routing is broken, so the observed
        # assertion failure is the route result and not shutdown cancellation.
        finished["one"].set()
        finished["two"].set()
        assert await asyncio.wait_for(manager.get_workflow_result("one"), TIMEOUT) == "one"
        assert await asyncio.wait_for(manager.get_workflow_result("two"), TIMEOUT) == "two"


@pytest.mark.asyncio
async def test_manager_rejects_active_duplicate_without_disturbing_original(memory_storage):
    # Scenario MA02: the first workflow is held at a host checkpoint while a
    # duplicate ID is rejected; the original remains live and can finish.
    from testing_utils import Gate, wait_for_gate

    gate = Gate()

    async def wait_for_release(value):
        await gate.wait()
        return value

    async with manager_factory(memory_storage, "duplicates", {"wait": wait_for_release}) as manager:
        await manager.start_workflow("wait", "same", {"ok": True})
        await wait_for_gate(gate)
        with pytest.raises(Exception, match="already exists"):
            await manager.start_workflow("wait", "same", "replacement")
        gate.release.set()
        assert await asyncio.wait_for(manager.get_workflow_result("same"), TIMEOUT) == {"ok": True}


@pytest.mark.asyncio
async def test_manager_restarts_unfinished_workflow_with_fresh_factories(memory_storage):
    # Scenario MA03: a workflow is suspended after a recorded effect. A fresh
    # manager and history factory are fresh; shared memory storage and a fresh host gate replay it.
    from quest import step
    from testing_utils import Gate, wait_for_gate

    gate, effects, reconstructed = Gate(), [], []

    @step
    async def record(value):
        effects.append(value)
        return value

    async def flow(value):
        reconstructed.append(value)
        result = await record(value)
        await gate.wait()
        return result

    async with manager_factory(memory_storage, "restart", {"flow": flow}) as manager:
        await manager.start_workflow("flow", "unfinished", "payload", delete_on_finish=False)
        await wait_for_gate(gate)

    gate = Gate()
    async with manager_factory(memory_storage, "restart", {"flow": flow}) as resumed:
        await wait_for_gate(gate)
        gate.release.set()
        assert await asyncio.wait_for(resumed.get_workflow_result("unfinished"), TIMEOUT) == "payload"
    assert effects == ["payload"]
    assert reconstructed == ["payload", "payload"]


@pytest.mark.asyncio
async def test_manager_namespaces_isolate_workflows_and_mixed_outcomes(memory_storage):
    # Scenarios MA04/MA11: distinct namespaces share one memory storage object.
    # One workflow fails while an unrelated workflow in the other namespace completes.

    async def good(value):
        return value

    async def bad():
        raise ValueError("isolated failure")

    async with manager_factory(memory_storage, "left", {"good": good, "bad": bad}) as left:
        async with manager_factory(memory_storage, "right", {"good": good}) as right:
            await left.start_workflow("bad", "bad-id", delete_on_finish=False)
            await right.start_workflow("good", "good-id", {"safe": True}, delete_on_finish=False)
            with pytest.raises(ValueError, match="isolated failure"):
                await asyncio.wait_for(left.get_workflow_result("bad-id"), TIMEOUT)
            assert await asyncio.wait_for(right.get_workflow_result("good-id"), TIMEOUT) == {"safe": True}


@pytest.mark.asyncio
async def test_manager_waits_for_pending_result_and_retains_outcomes_after_restart(tmp_path, memory_storage):
    # Scenarios MA05/MA06: result lookup blocks while execution is held in-memory, then
    # returns its result. A separate writer process awaits both outcomes and exits
    # normally; a fresh reader retrieves the persisted outcomes repeatedly.
    from testing_utils import Gate, wait_for_gate

    gate = Gate()

    async def pending(value):
        await gate.wait()
        return value

    async def failure():
        raise ValueError("retained failure")

    async with manager_factory(memory_storage, "pending", {"pending": pending}) as manager:
        await manager.start_workflow("pending", "success", [1, 2], delete_on_finish=False)
        await wait_for_gate(gate)
        pending_result = asyncio.create_task(manager.get_workflow_result("success"))
        assert not pending_result.done()
        gate.release.set()
        assert await asyncio.wait_for(pending_result, TIMEOUT) == [1, 2]

    worker = textwrap.dedent(r'''
        import asyncio, json, sys
        from pathlib import Path
        from quest import LocalFileSystemBlobStorage, NoOpSerializer, PersistentHistory, WorkflowManager
        root = Path(sys.argv[1]); phase = sys.argv[2]
        async def good(): return [1, 2]
        async def bad():
            raise ValueError("retained failure")
        storage = LocalFileSystemBlobStorage(root)
        def history(wid): return PersistentHistory(wid, storage)
        def factory(kind): return {"good": good, "bad": bad}[kind]
        async def main():
            async with WorkflowManager("retained", storage, history, factory, NoOpSerializer()) as manager:
                if phase == "write":
                    await manager.start_workflow("good", "retained-success", delete_on_finish=False)
                    success = await asyncio.wait_for(manager.get_workflow_result("retained-success"), 4)
                    await manager.start_workflow("bad", "retained-error", delete_on_finish=False)
                    try:
                        await asyncio.wait_for(manager.get_workflow_result("retained-error"), 4)
                    except ValueError as error:
                        failure = str(error)
                    else:
                        raise AssertionError("expected the retained workflow failure to be raised")
                    print(json.dumps({"success": success, "failure": failure}), flush=True)
                else:
                    success = await asyncio.wait_for(manager.get_workflow_result("retained-success"), 4)
                    repeated_success = await asyncio.wait_for(manager.get_workflow_result("retained-success"), 4)
                    failures = []
                    for _ in range(2):
                        try:
                            await asyncio.wait_for(manager.get_workflow_result("retained-error"), 4)
                        except ValueError as error:
                            failures.append(str(error))
                    print(json.dumps({"success": success, "repeated_success": repeated_success,
                                      "failures": failures}), flush=True)
        asyncio.run(main())
    ''')

    async def run_worker(phase):
        with tempfile.TemporaryFile(mode="w+t") as worker_stderr:
            process = subprocess.Popen(
                [sys.executable, "-c", worker, str(tmp_path), phase],
                stdout=subprocess.PIPE, stderr=worker_stderr, text=True,
            )
            try:
                try:
                    stdout, _ = await asyncio.wait_for(
                        asyncio.to_thread(process.communicate, timeout=TIMEOUT), TIMEOUT + 1
                    )
                except subprocess.TimeoutExpired as error:
                    worker_stderr.flush()
                    worker_stderr.seek(0)
                    stderr = worker_stderr.read()
                    raise AssertionError(
                        f"{phase} worker timed out: stdout={error.stdout!r}, stderr={stderr!r}"
                    ) from error
                worker_stderr.flush()
                worker_stderr.seek(0)
                stderr = worker_stderr.read()
                assert process.returncode == 0, stderr
                return json.loads(stdout)
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        await asyncio.to_thread(process.wait, TIMEOUT)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        await asyncio.to_thread(process.wait, TIMEOUT)

    assert await run_worker("write") == {"success": [1, 2], "failure": "retained failure"}
    assert await run_worker("read") == {
        "success": [1, 2], "repeated_success": [1, 2],
        "failures": ["retained failure", "retained failure"],
    }


@pytest.mark.asyncio
async def test_manager_deletion_policy_and_missing_targets(memory_storage):
    # Scenarios MA07/MA10: delete_on_finish removes completed workflows, while
    # default delete-on-finish removes completed workflows. Missing IDs reject
    # result lookup and deletion without affecting other workflows.
    async def finish(value):
        return value

    async with manager_factory(memory_storage, "deletion", {"finish": finish}) as manager:
        await manager.start_workflow("finish", "discard", 1)
        assert await asyncio.wait_for(manager.get_workflow_result("discard"), TIMEOUT) == 1
        async def wait_until_removed():
            while manager.has_workflow("discard"):
                await asyncio.sleep(0)
        await asyncio.wait_for(wait_until_removed(), TIMEOUT)
        with pytest.raises(Exception, match="does not exist"):
            await manager.get_workflow_result("missing")
        with pytest.raises(Exception, match="not found"):
            await manager.delete_workflow("missing")

    async with manager_factory(memory_storage, "deletion", {"finish": finish}) as reopened:
        with pytest.raises(Exception, match="does not exist"):
            await reopened.get_workflow_result("discard")


@pytest.mark.asyncio
async def test_manager_discovers_unfinished_workflow_after_abrupt_process_exit(tmp_path):
    # Scenario MA13: the first process is terminated after its completed step has
    # written an external witness and before the queue-based workflow completes.
    # A fresh manager must be able to route the public inbox.put stream and replay
    # the step without repeating its externally witnessed side effect.
    worker = textwrap.dedent(r'''
        import asyncio, json, sys
        from pathlib import Path
        from quest import LocalFileSystemBlobStorage, NoOpSerializer, PersistentHistory, Queue, WorkflowManager, step
        root = Path(sys.argv[1]); phase = sys.argv[2]
        witness = root / "effect.json"
        @step
        async def mark():
            with witness.open("a") as marker:
                marker.write("seen\n")
            return "marked"
        async def flow():
            await mark()
            inbox = Queue(None, "inbox")
            async with inbox:
                if phase == "start": print("READY", flush=True)
                return await inbox.get()
        storage = LocalFileSystemBlobStorage(root)
        def history(wid): return PersistentHistory(wid, storage)
        def factory(_): return flow
        async def main():
            async with WorkflowManager("proc", storage, history, factory, NoOpSerializer()) as manager:
                if phase == "start":
                    await manager.start_workflow("flow", "durable")
                    await asyncio.Event().wait()
                else:
                    try:
                        async with manager.resource_stream("durable", [None]) as stream:
                            async def matching_snapshot():
                                while True:
                                    view = await anext(stream)
                                    if (None, "put") in view.actions:
                                        return view
                            view = await asyncio.wait_for(matching_snapshot(), 4)
                        print(json.dumps({"routed": (None, "put") in view.actions,
                                          "witness_count": len(witness.read_text().splitlines())}), flush=True)
                    except Exception as error:
                        print(json.dumps({"route_error": f"{type(error).__name__}: {error}",
                                          "witness_count": len(witness.read_text().splitlines())}), flush=True)
        asyncio.run(main())
    ''')
    with tempfile.TemporaryFile(mode="w+t") as first_stderr:
        first = subprocess.Popen(
            [sys.executable, "-c", worker, str(tmp_path), "start"],
            stdout=subprocess.PIPE, stderr=first_stderr, text=True,
        )
        try:
            try:
                ready = await asyncio.wait_for(asyncio.to_thread(first.stdout.readline), TIMEOUT)
            except asyncio.TimeoutError as error:
                first_stderr.flush()
                first_stderr.seek(0)
                stderr = first_stderr.read()
                raise AssertionError(f"startup timed out waiting for READY; stderr={stderr!r}") from error
            first_stderr.flush()
            first_stderr.seek(0)
            stderr = first_stderr.read()
            assert ready == "READY\n", f"startup output was {ready!r}; stderr={stderr!r}"
            assert (tmp_path / "effect.json").read_text().splitlines() == ["seen"]
        finally:
            if first.poll() is None:
                first.terminate()
                try:
                    await asyncio.to_thread(first.wait, TIMEOUT)
                except subprocess.TimeoutExpired:
                    first.kill()
                    await asyncio.to_thread(first.wait, TIMEOUT)

    second = subprocess.Popen(
        [sys.executable, "-c", worker, str(tmp_path), "resume"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        stdout, stderr = await asyncio.wait_for(
            asyncio.to_thread(second.communicate, timeout=TIMEOUT), TIMEOUT + 1
        )
        assert second.returncode == 0, stderr
        observation = json.loads(stdout)
    finally:
        if second.poll() is None:
            second.terminate()
            try:
                await asyncio.to_thread(second.wait, TIMEOUT)
            except subprocess.TimeoutExpired:
                second.kill()
                await asyncio.to_thread(second.wait, TIMEOUT)

    assert observation == {"routed": True, "witness_count": 1}, (
        "fresh-process public inbox.put routing should resume the interrupted "
        f"workflow exactly once; observed {observation!r}"
    )

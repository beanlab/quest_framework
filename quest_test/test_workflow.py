import asyncio

import pytest

from quest import ListHistory, Action, InMemoryBlobStorage, PersistentHistory, State, Workflow, step
from testing_utils import Gate, next_snapshot, snapshot_matching, wait_for, wait_for_gate


async def _stream_outcome(stream):
    try:
        return await anext(stream)
    except BaseException as error:
        return error


async def _workflow_outcome(workflow):
    try:
        return await workflow
    except BaseException as error:
        return error


@pytest.mark.asyncio
async def test_workflow_arguments_and_return_value_are_visible_to_external_awaiter():
    # Scenario WF01: constructor positional/keyword arguments reach the workflow,
    # and its result (including None by convention) is checked outside workflow code.
    observed = []

    async def workflow(label, *, payload=None):
        observed.append((label, payload))
        return {"label": label, "payload": payload}

    async with Workflow("wf-args", workflow, "run", payload=None) as running:
        # Awaiting the public Workflow is the contract under test. Current
        # implementation may expose the known result-drop defect here.
        assert await asyncio.wait_for(running, timeout=3) == {"label": "run", "payload": None}
    assert observed == [("run", None)]


@pytest.mark.asyncio
async def test_workflow_none_result_is_a_normal_public_outcome():
    # Scenario WF01: None is an ordinary workflow result and reaches the external awaiter.
    async def workflow():
        return None

    async with Workflow("wf-none", workflow) as running:
        assert await asyncio.wait_for(running, timeout=3) is None


@pytest.mark.asyncio
async def test_workflow_task_handle_success_and_failure_match_workflow_await():
    # Scenario WF02: success and failure propagate through both public awaiters;
    # no stable task identity is assumed between property accesses.
    async def success():
        return None

    async with Workflow("wf-task-success", success) as running:
        assert await asyncio.wait_for(running, timeout=3) is None
        assert await asyncio.wait_for(running.task, timeout=3) is None

    async def failure():
        raise ValueError("workflow failed")

    async with Workflow("wf-task-failure", failure) as running:
        with pytest.raises(ValueError, match="workflow failed"):
            await asyncio.wait_for(running, timeout=3)
        with pytest.raises(ValueError, match="workflow failed"):
            await asyncio.wait_for(running.task, timeout=3)


@pytest.mark.asyncio
async def test_workflow_suspend_and_reopen_shared_memory_history():
    # Scenario WF03: a completed step's effect survives clean suspension, while
    # workflow-local values are rebuilt with fresh resources over shared in-memory
    # storage. This verifies replay, not JSON serialization or disk durability.
    storage, effects, reconstructed = InMemoryBlobStorage(), [], []
    gate = Gate()

    @step
    async def record(value):
        effects.append(value)
        return value

    async def workflow(prefix, *, suffix):
        local = [prefix, await record("completed")]
        reconstructed.append(local)
        await gate.wait()
        return {"local": local, "suffix": suffix}

    def fresh_history():
        return PersistentHistory("wf-reopen", storage)

    async with Workflow("wf-reopen", workflow, "prefix", suffix=None, storage=fresh_history()):
        await wait_for_gate(gate)
    gate = Gate()
    async with Workflow("wf-reopen", workflow, "prefix", suffix=None, storage=fresh_history()) as resumed:
        await wait_for_gate(gate)
        gate.release.set()
        # Exercise external completion without asserting the known result defect.
        await asyncio.wait_for(resumed, timeout=3)
    assert effects == ["completed"]
    assert reconstructed == [["prefix", "completed"], ["prefix", "completed"]]


@pytest.mark.asyncio
async def test_workflow_multiple_recoveries_do_not_repeat_completed_effects():
    # Scenario WF04: retain history across two successive checkpoints. Each
    # attempt creates fresh workflow/history objects and gates over shared
    # in-memory storage; completed effects replay without re-execution while
    # local reconstruction runs once per attempt. This is not disk recovery.
    storage, effects, visited = InMemoryBlobStorage(), [], []
    gates = {"one": Gate(), "two": Gate()}

    @step
    async def effect(label):
        effects.append(label)
        return label

    async def workflow():
        visited.append("start")
        assert await effect("first") == "first"
        await gates["one"].wait()
        assert await effect("second") == "second"
        await gates["two"].wait()
        assert await effect("third") == "third"

    def fresh_history():
        return PersistentHistory("wf-recoveries", storage)

    # Attempt 1 completes the first effect and is suspended at checkpoint one.
    async with Workflow("wf-recoveries", workflow, storage=fresh_history()):
        await wait_for_gate(gates["one"])

    # Attempt 2 rebuilds local state, recovers the first effect from shared storage, then
    # completes the second effect and is suspended at checkpoint two.
    gates = {"one": Gate(), "two": Gate()}
    async with Workflow("wf-recoveries", workflow, storage=fresh_history()):
        await wait_for_gate(gates["one"])
        gates["one"].release.set()
        await wait_for_gate(gates["two"])

    # Attempt 3 rebuilds again and recovers both completed effects before the
    # final step completes with a third fresh history and the same storage object.
    gates = {"one": Gate(), "two": Gate()}
    gates["one"].release.set()
    gates["two"].release.set()
    async with Workflow("wf-recoveries", workflow, storage=fresh_history()) as resumed:
        await asyncio.wait_for(resumed, timeout=3)
    assert effects == ["first", "second", "third"]
    assert visited == ["start", "start", "start"]


@pytest.mark.asyncio
async def test_workflow_active_stream_initial_view_and_independent_observers():
    # Scenario WF06/WF08: observers select only explicitly supplied identities;
    # an empty initial view is valid and closing one observer leaves another usable.
    setup, allow_resources, ready, finish = (asyncio.Event() for _ in range(4))

    async def workflow():
        setup.set()
        await allow_resources.wait()
        async with State(None, "public", "open"):
            async with State("alice", "private", 7):
                ready.set()
                await finish.wait()

    async with Workflow("wf-observers", workflow) as running:
        async with running.resource_stream(["bob"]) as bob:
            assert (await next_snapshot(bob, timeout=3)).state == []
        await wait_for(setup)
        allow_resources.set()
        await wait_for(ready)
        async with running.resource_stream([None]) as public:
            assert (await next_snapshot(public, timeout=3)).state == [(None, "public", "open")]
        async with running.resource_stream(["alice"]) as alice:
            assert (await next_snapshot(alice, timeout=3)).state == [("alice", "private", 7)]
            async with running.resource_stream([None, "alice"]) as combined:
                snapshot = await next_snapshot(combined, timeout=3)
                assert snapshot.state == [(None, "public", "open"), ("alice", "private", 7)]
            finish.set()
            with pytest.raises(StopAsyncIteration):
                await next_snapshot(alice, timeout=3)
        await asyncio.wait_for(running, timeout=3)


@pytest.mark.asyncio
async def test_slow_workflow_stream_reports_latest_coalesced_view():
    # Scenario WF07: keep the observer idle during rapid updates and assert the
    # latest current view, not an event-log guarantee for intermediate values.
    entered, update, finish, complete = (asyncio.Event() for _ in range(4))
    values = []

    async def workflow():
        async with State(None, "version", 0) as state:
            entered.set()
            await update.wait()
            for version in (1, 2, 3):
                await state.set(version)
                values.append(await state.get())
            finish.set()
            await complete.wait()

    async with Workflow("wf-coalesce", workflow) as running:
        await wait_for(entered)
        async with running.resource_stream([None]) as stream:
            assert (await next_snapshot(stream, timeout=3)).state == [(None, "version", 0)]
            update.set()
            await wait_for(finish)
            latest = await snapshot_matching(
                stream, lambda view: view.state == [(None, "version", 3)], timeout=3
            )
            assert latest.state == [(None, "version", 3)]
            complete.set()
            with pytest.raises(StopAsyncIteration):
                await next_snapshot(stream, timeout=3)
        await asyncio.wait_for(running, timeout=3)
    assert values == [1, 2, 3]


@pytest.mark.asyncio
async def test_active_stream_completion_and_unhandled_failure_are_terminal():
    # Scenario WF05/WF09: a caught error permits continuation; active streams
    # close on normal completion and must report a terminal unhandled failure.
    entered, finish = asyncio.Event(), asyncio.Event()

    async def successful():
        try:
            raise ValueError("handled")
        except ValueError:
            pass
        async with Action(None, "ready", lambda: "ok"):
            entered.set()
            await finish.wait()

    async with Workflow("wf-terminal-success", successful) as running:
        await wait_for(entered)
        async with running.resource_stream([None]) as stream:
            assert (await next_snapshot(stream, timeout=3)).actions == [(None, "ready")]
            finish.set()
            with pytest.raises(StopAsyncIteration):
                await next_snapshot(stream, timeout=3)
        await asyncio.wait_for(running, timeout=3)

    gate, failed_entered = Gate(), asyncio.Event()

    async def failing():
        async with State(None, "before-failure", True):
            failed_entered.set()
            await gate.wait()
        raise LookupError("terminal")

    async with Workflow("wf-terminal-failure", failing) as running:
        await wait_for(failed_entered)
        async with running.resource_stream([None]) as stream:
            assert (await next_snapshot(stream, timeout=3)).state == [(None, "before-failure", True)]
            gate.release.set()
            # Collect both public outcomes before asserting, so a stream defect
            # cannot hide whether the workflow awaiter also received its failure.
            stream_outcome, workflow_outcome = await asyncio.wait_for(
                asyncio.gather(
                    _stream_outcome(stream), _workflow_outcome(running),
                    return_exceptions=True,
                ),
                timeout=3,
            )
        assert isinstance(workflow_outcome, LookupError), workflow_outcome
        assert isinstance(stream_outcome, LookupError), stream_outcome


@pytest.mark.asyncio
async def test_replay_stream_first_view_is_current_not_historical():
    # Scenario WF10: the first stream view after reopen is the current empty view;
    # a previously published scene is replayed and withdrawn without publication.
    history = ListHistory()
    stage = {"historical": Gate(), "live": Gate()}
    current_ready = asyncio.Event()

    async def workflow():
        async with State(None, "scene", "old"):
            pass
        await stage["historical"].wait()
        async with State(None, "scene", "current"):
            current_ready.set()
            await stage["live"].wait()

    async with Workflow("wf-replay-view", workflow, storage=history):
        await wait_for_gate(stage["historical"])
    stage = {"historical": Gate(), "live": Gate()}
    async with Workflow("wf-replay-view", workflow, storage=history) as resumed:
        async with resumed.resource_stream([None]) as stream:
            first = await next_snapshot(stream, timeout=3)
            assert first.state == []
            stage["historical"].release.set()
            await wait_for(current_ready)
            current = await snapshot_matching(
                stream, lambda view: view.state == [(None, "scene", "current")], timeout=3
            )
            assert current.state == [(None, "scene", "current")]
            stage["live"].release.set()
        await asyncio.wait_for(resumed, timeout=3)


@pytest.mark.asyncio
async def test_concurrent_bare_workflows_are_isolated():
    # Scenario WF12: concurrent bare workflows have independent histories,
    # surfaces, and action outcomes despite using the same resource name.
    ready = {name: asyncio.Event() for name in ("left", "right")}
    finish = {name: asyncio.Event() for name in ("left", "right")}
    histories = {name: ListHistory() for name in ("left", "right")}

    async def make_workflow(name):
        async def identify():
            return name

        async with State(None, "owner", name):
            async with Action(None, "identify", identify):
                ready[name].set()
                await finish[name].wait()

    async with Workflow("wf-left", lambda: make_workflow("left"), storage=histories["left"]) as left:
        async with Workflow("wf-right", lambda: make_workflow("right"), storage=histories["right"]) as right:
            await wait_for(ready["left"])
            await wait_for(ready["right"])
            async with left.resource_stream([None]) as left_stream:
                assert (await next_snapshot(left_stream, timeout=3)).state == [(None, "owner", "left")]
            async with right.resource_stream([None]) as right_stream:
                assert (await next_snapshot(right_stream, timeout=3)).state == [(None, "owner", "right")]
            assert await left.invoke_action(None, "identify") == "left"
            assert await right.invoke_action(None, "identify") == "right"
            finish["left"].set()
            finish["right"].set()
            await asyncio.wait_for(left, timeout=3)
            await asyncio.wait_for(right, timeout=3)

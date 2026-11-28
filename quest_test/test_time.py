import asyncio

import pytest

from quest import ListHistory, Queue, Workflow, get_current_timestamp, step, task, when
from testing_utils import Gate, wait_for_gate


async def later_than(timestamp):
    """Wait boundedly for a real clock value beyond an explicit witness."""
    deadline = asyncio.get_running_loop().time() + 2
    while True:
        current = get_current_timestamp()
        if current > timestamp:
            return current
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(f"Clock did not advance beyond witnessed boundary {timestamp!r}")
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_clock_values_interoperate_and_fresh_when_is_bounded_by_live_time():
    # Scenario TI01/TI02: compare the public clock values and bound fresh-workflow
    # time by real observations, without requiring exact values or monotonicity.
    before = get_current_timestamp()
    observed = []

    async def workflow():
        observed.append(when())

    async with Workflow("time-fresh", workflow) as running:
        await asyncio.wait_for(running, timeout=2)
    after = get_current_timestamp()

    # All values share a comparable timestamp type; the fresh workflow's value
    # falls within its surrounding witnessed clock reads.
    assert before <= observed[0] <= after
    assert get_current_timestamp() >= before


@pytest.mark.asyncio
async def test_replay_event_time_and_transition_to_current_time():
    # Scenario TI03/TI04: replay a step, task, and resource-event phase whose
    # live-time witnesses are distinct, then observe current time after the
    # final historical event. Phase bounds avoid assuming an exact event edge.
    history = ListHistory()
    gates = {"initial": Gate()}
    live_bounds = {}
    replay_times = {}
    caught_up = []
    replaying = False

    @step
    async def mark(label):
        return label

    @task
    async def worker():
        return await mark("task")

    async def workflow():
        before = get_current_timestamp()
        assert await mark("first") == "first"
        after = get_current_timestamp()
        live_bounds.setdefault("step", (before, after))
        if replaying:
            replay_times["step"] = when()
        await later_than(after)

        before = get_current_timestamp()
        assert await worker() == "task"
        after = get_current_timestamp()
        live_bounds.setdefault("task", (before, after))
        if replaying:
            replay_times["task"] = when()
        await later_than(after)

        async with Queue(None, "time-events") as queue:
            before = get_current_timestamp()
            await queue.put("resource")
            after = get_current_timestamp()
            live_bounds.setdefault("resource", (before, after))
            if replaying:
                # The get remains historical, so this sample is still during
                # replay rather than the post-catch-up current-time phase.
                replay_times["resource"] = when()
            assert await queue.get() == "resource"

        if replaying:
            # The queue put/get are the final recorded operations. Once they
            # have replayed, when() must be bounded by current clock witnesses.
            before_caught_up = get_current_timestamp()
            caught_up.append(when())
            after_caught_up = get_current_timestamp()
            assert before_caught_up <= caught_up[-1] <= after_caught_up
        await gates["initial"].wait()

    # Record distinct step/task/resource phases and suspend at a fresh host
    # gate; the workflow-owned Queue is reconstructed on the replay attempt.
    async with Workflow("time-replay", workflow, storage=history):
        await wait_for_gate(gates["initial"])
    assert live_bounds["step"][1] < live_bounds["task"][0]
    assert live_bounds["task"][1] < live_bounds["resource"][0]

    final_historical_bound = live_bounds["resource"][1]
    restart_floor = await later_than(final_historical_bound)
    gates["initial"] = Gate()
    replaying = True
    async with Workflow("time-replay", workflow, storage=history) as resumed:
        await wait_for_gate(gates["initial"])
        gates["initial"].release.set()
        await asyncio.wait_for(resumed, timeout=2)
    restart_after = get_current_timestamp()

    # During each phase, when() belongs to that phase's witnessed historical
    # interval—not the strictly later restart clock or another phase's clock.
    for phase in ("step", "task", "resource"):
        lower, upper = live_bounds[phase]
        assert lower <= replay_times[phase] <= upper
    assert restart_floor > final_historical_bound
    assert restart_floor <= caught_up[0] <= restart_after
    assert set(replay_times) == {"step", "task", "resource"}
    assert len(caught_up) == 1


@pytest.mark.asyncio
async def test_compatible_release_keeps_old_history_paths_and_uses_new_path_live():
    # Scenario TI05: a release preserves the path selected for history at two
    # different checkpoints, while work after the witnessed release uses the
    # new path. A third, fresh workflow starts after that release as well.
    histories = {"A": ListHistory(), "AB": ListHistory()}
    checkpoints = {"A": {"after_a": Gate(), "after_b": Gate()},
                   "AB": {"after_a": Gate(), "after_b": Gate()}}
    live_times = {}
    branches = {"A": [], "AB": [], "fresh": []}
    release = None

    @step
    async def record(label):
        return label

    async def workflow(kind):
        assert await record("A") == "A"
        live_times.setdefault(kind, {})["A"] = get_current_timestamp()
        if kind != "fresh":
            await checkpoints[kind]["after_a"].wait()
        if release is None or when() < release:
            label = "old-B"
        else:
            label = "new-B"
        branches.setdefault(kind, []).append(label)
        assert await record(label) == label
        live_times.setdefault(kind, {})["B"] = get_current_timestamp()
        if kind != "fresh":
            await checkpoints[kind]["after_b"].wait()
        if release is None or when() < release:
            label = "old-C"
        else:
            label = "new-C"
        branches.setdefault(kind, []).append(label)
        assert await record(label) == label

    # Save an early history after A and a later history after B, using the same
    # deterministic pre-release path and fresh workflow-owned execution each time.
    for kind in ("A", "AB"):
        async with Workflow(f"time-release-{kind}", lambda kind=kind: workflow(kind), storage=histories[kind]):
            await wait_for_gate(checkpoints[kind]["after_a"])
            if kind == "AB":
                checkpoints[kind]["after_a"].release.set()
                await wait_for_gate(checkpoints[kind]["after_b"])

    # Establish a strictly later actual-clock boundary with bounded polling; no
    # sleep or monotonic-wall-clock assumption is used for release ordering.
    release = await later_than(live_times["AB"]["B"])

    # Replay each old history under the compatible branch, then use a new gate
    # set and finish the workflow. At the first history's live B, and the later
    # history's live C, the new code is selected after release.
    for kind in ("A", "AB"):
        checkpoints[kind] = {"after_a": Gate(), "after_b": Gate()}
        async with Workflow(f"time-release-{kind}", lambda kind=kind: workflow(kind), storage=histories[kind]) as resumed:
            await wait_for_gate(checkpoints[kind]["after_a"])
            checkpoints[kind]["after_a"].release.set()
            await wait_for_gate(checkpoints[kind]["after_b"])
            checkpoints[kind]["after_b"].release.set()
            await asyncio.wait_for(resumed, timeout=2)

    # These witnesses prove the early history reaches new live B, while the
    # later history retains its old recorded B path and takes new live C.
    assert branches["A"] == ["new-B", "new-C"]
    assert branches["AB"] == ["old-B", "old-B", "new-C"]

    # A fresh post-release workflow takes only new branches. Historical recorded
    # calls were accepted unchanged; the new labels occur only in live execution.
    async with Workflow("time-release-fresh", lambda: workflow("fresh")) as fresh:
        await asyncio.wait_for(fresh, timeout=2)
    assert branches["fresh"] == ["new-B", "new-C"]


@pytest.mark.asyncio
async def test_incompatible_time_selected_history_path_is_rejected():
    # Scenario TI07: the same workflow entrypoint selects the old path while
    # recording and an incompatible path on replay, using a witnessed release.
    release = get_current_timestamp()
    await later_than(release)
    history = ListHistory()
    gate = Gate()
    replaying = False
    selected_paths = []

    @step
    async def before_step():
        return "before"

    @step
    async def old_path_step():
        return "old-path"

    @step
    async def incompatible_new_path_step():
        return "incompatible-new-path"

    async def workflow():
        await before_step()
        # The first, fresh-history pass records the known-compatible branch;
        # replay then uses public workflow time to choose its incompatible path.
        replay_time = when() if replaying else None
        label = "old-path" if replay_time is None or replay_time < release else "incompatible-new-path"
        selected_paths.append((replaying, label, replay_time))
        if label == "old-path":
            await old_path_step()
        else:
            await incompatible_new_path_step()
        if not replaying:
            await gate.wait()

    async with Workflow("time-incompatible", workflow, storage=history):
        await wait_for_gate(gate)
    assert selected_paths == [(False, "old-path", None)]

    replaying = True
    # Avoid Quest's private mismatch exception type. The branch witness proves
    # setup and time selection succeeded; reject timeout/AttributeError so an
    # unrelated failure cannot masquerade as the intended history mismatch.
    with pytest.raises(Exception) as failure:
        async with Workflow("time-incompatible", workflow, storage=history) as resumed:
            await asyncio.wait_for(resumed, timeout=2)
    assert not isinstance(failure.value, (asyncio.TimeoutError, AttributeError))
    assert selected_paths[1][:2] == (True, "incompatible-new-path")
    assert selected_paths[1][2] >= release
    assert "old_path_step" in str(failure.value)
    assert "incompatible_new_path_step" in str(failure.value)

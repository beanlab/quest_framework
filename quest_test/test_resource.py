import asyncio

import pytest

from quest import ListHistory, Resource, State, Workflow, action, step
from testing_utils import snapshot_matching as _matching_snapshot, wait_for


async def snapshot_matching(stream, predicate):
    return await _matching_snapshot(stream, predicate, timeout=3)


@pytest.mark.asyncio
async def test_resource_registers_multiple_actions_and_member_states_then_cleans_up():
    # Scenarios RE01, RE02, and RE07: a resource combines multiple decorator
    # forms with member State, publishes the intended surface, updates state
    # through an external action, and removes all members on normal exit.
    entered = asyncio.Event()
    finish = asyncio.Event()
    complete = asyncio.Event()
    allow_complete = asyncio.Event()
    calls = []

    class Dashboard(Resource):
        def __init__(self):
            super().__init__("viewer", "dashboard")
            self.status = State("viewer", "status", {"ready": False})
            self.count = State("viewer", "count", 0)

        @action
        async def refresh(self):
            calls.append("refresh")
            await self.status.set({"ready": True})
            return await self.status.get()

        @action()
        async def reset(self):
            calls.append("reset")
            await self.count.set(0)
            return await self.count.get()

        @action(name="publish")
        async def update_count(self, value):
            calls.append(("publish", value))
            await self.count.set(value)
            return value

    async def workflow():
        async with Dashboard():
            entered.set()
            await finish.wait()
        complete.set()
        await allow_complete.wait()

    async with Workflow("resource-registration", workflow) as running:
        async with running.resource_stream(["viewer"]) as stream:
            current = await snapshot_matching(
                stream, lambda view: ("viewer", "dashboard.refresh") in view.actions
            )
            assert set(current.actions) == {
                ("viewer", "dashboard.refresh"),
                ("viewer", "dashboard.reset"),
                ("viewer", "dashboard.publish"),
            }
            assert len(current.state) == 2
            assert ("viewer", "status", {"ready": False}) in current.state
            assert ("viewer", "count", 0) in current.state
            await wait_for(entered)
            assert await running.invoke_action("viewer", "dashboard.refresh") == {"ready": True}
            updated = await snapshot_matching(
                stream, lambda view: ("viewer", "status", {"ready": True}) in view.state
            )
            assert set(updated.actions) == set(current.actions)
            assert await running.invoke_action("viewer", "dashboard.publish", 7) == 7
            assert await running.invoke_action("viewer", "dashboard.reset") == 0
            assert calls == ["refresh", ("publish", 7), "reset"]
            finish.set()
            removed = await snapshot_matching(stream, lambda view: not view.actions and not view.state)
            assert removed.actions == []
            assert removed.state == []
            allow_complete.set()
        await asyncio.wait_for(running, timeout=3)
    assert complete.is_set()


@pytest.mark.asyncio
async def test_resource_methods_route_internally_and_replay_nested_calls():
    # Scenario RE03: workflow code invokes decorated methods through Quest's
    # internal route, and one decorated method calls another. Reconstructing
    # after a completed step repeats ordinary method effects in recorded order,
    # while the completed step effect is not repeated; this is not method caching.
    history = ListHistory()
    method_effects = []
    step_effects = []
    gate = asyncio.Event()
    reached = asyncio.Event()

    @step
    async def recorded_value(value):
        step_effects.append(value)
        return value * 10

    class Calculator(Resource):
        def __init__(self):
            super().__init__(None, "calc")

        @action
        async def leaf(self, value):
            method_effects.append(("leaf", value))
            return await recorded_value(value)

        @action(name="combine")
        async def parent(self, value):
            method_effects.append(("parent", value))
            return await self.leaf(value) + 1

    observed = []

    async def workflow():
        async with Calculator() as calculator:
            observed.append(await calculator.parent(4))
            reached.set()
            await gate.wait()

    async with Workflow("resource-internal-replay", workflow, storage=history):
        await wait_for(reached)
    assert method_effects == [("parent", 4), ("leaf", 4)]
    assert step_effects == [4]

    # Fresh host controls and a fresh workflow rebuild the same resource path.
    gate = asyncio.Event()
    reached = asyncio.Event()
    async with Workflow("resource-internal-replay", workflow, storage=history) as resumed:
        await wait_for(reached)
        gate.set()
        await asyncio.wait_for(resumed, timeout=3)

    # Parent and nested leaf both run again in order; only the completed step
    # supplies its result. The ordinary workflow receives that result twice.
    assert observed == [41, 41]
    assert method_effects == [("parent", 4), ("leaf", 4)] * 2
    assert step_effects == [4]


@pytest.mark.asyncio
async def test_internal_only_resource_method_is_callable_but_hidden_externally():
    # Scenario RE04: an external=False decorated method remains available through
    # the resource's internal managed route but is neither published nor accepted
    # by Workflow.invoke_action, even when its complete name is known.
    entered = asyncio.Event()
    finish = asyncio.Event()
    results = []

    class Internal(Resource):
        def __init__(self):
            super().__init__("staff", "maintenance")

        @action(name="rebuild", external=False)
        async def rebuild_index(self):
            return "rebuilt"

        @action
        async def public(self):
            results.append(await self.rebuild_index())
            return "ready"

    async def workflow():
        async with Internal() as resource:
            results.append(await resource.public())
            entered.set()
            await finish.wait()

    async with Workflow("resource-hidden", workflow) as running:
        async with running.resource_stream(["staff"]) as stream:
            view = await snapshot_matching(
                stream, lambda snapshot: ("staff", "maintenance.public") in snapshot.actions
            )
            assert view.actions == [("staff", "maintenance.public")]
            await wait_for(entered)
            with pytest.raises(Exception):
                await running.invoke_action("staff", "maintenance.rebuild")
            assert await running.invoke_action("staff", "maintenance.public") == "ready"
            finish.set()
        await asyncio.wait_for(running, timeout=3)
    # The public resource method invokes the hidden method internally as well;
    # neither call creates a host-visible route for that hidden method.
    assert results == ["rebuilt", "ready", "rebuilt"]


@pytest.mark.asyncio
async def test_resource_scope_and_action_names_are_independent():
    # Scenario RE05: same identity with distinct resource names and distinct
    # identities with the same resource name expose independent actions/states.
    ready = asyncio.Event()
    finish = asyncio.Event()
    reads = []

    class Named(Resource):
        def __init__(self, identity, name, value):
            super().__init__(identity, name)
            self.value = State(identity, f"{name}.value", value)

        @action
        async def read(self):
            result = await self.value.get()
            reads.append(result)
            return result

    async def workflow():
        async with Named("alice", "left", "A"), Named("alice", "right", "B"), Named("bob", "left", "C"):
            ready.set()
            await finish.wait()

    async with Workflow("resource-names", workflow) as running:
        async with running.resource_stream(["alice"]) as alice_stream:
            alice = await snapshot_matching(
                alice_stream, lambda view: ("alice", "left.read") in view.actions
            )
            assert set(alice.actions) == {("alice", "left.read"), ("alice", "right.read")}
            assert set(alice.state) == {
                ("alice", "left.value", "A"), ("alice", "right.value", "B")
            }
            await wait_for(ready)
            async with running.resource_stream(["bob"]) as bob_stream:
                bob = await snapshot_matching(
                    bob_stream, lambda view: ("bob", "left.read") in view.actions
                )
                assert bob.actions == [("bob", "left.read")]
                assert bob.state == [("bob", "left.value", "C")]
            assert await running.invoke_action("alice", "left.read") == "A"
            assert await running.invoke_action("alice", "right.read") == "B"
            assert await running.invoke_action("bob", "left.read") == "C"
            finish.set()
        await asyncio.wait_for(running, timeout=3)
    assert reads == ["A", "B", "C"]


@pytest.mark.asyncio
async def test_resource_phase_reuse_replays_current_implementation_only():
    # Scenario RE08: two resource phases reuse a resource name sequentially.
    # Replay rebuilds the finished first phase and publishes only the currently
    # active second phase, whose implementation must not be stale or confused.
    history = ListHistory()
    invocations = []
    active = asyncio.Event()
    finish = asyncio.Event()
    first_phase_exited = asyncio.Event()
    between_phases = asyncio.Event()

    class FirstPhase(Resource):
        def __init__(self):
            super().__init__("operator", "phase")

        @action
        async def run(self):
            invocations.append("first")
            return "first-result"

    class SecondPhase(Resource):
        def __init__(self):
            super().__init__("operator", "phase")

        @action
        async def run(self):
            invocations.append("second")
            return "second-result"

    internal_results = []

    async def workflow():
        async with FirstPhase() as first:
            internal_results.append(await first.run())
        first_phase_exited.set()
        await between_phases.wait()
        async with SecondPhase() as second:
            active.set()
            internal_results.append(await second.run())
            await finish.wait()

    # Initial execution records phase-one cleanup and reaches phase two.
    async with Workflow("resource-phases", workflow, storage=history) as first:
        await wait_for(first_phase_exited)
        # Pause between scopes so absence of the finished phase is observable.
        async with first.resource_stream(["operator"]) as stream:
            removed = await snapshot_matching(stream, lambda view: not view.actions and not view.state)
            assert removed.actions == []
            assert removed.state == []
        between_phases.set()
        await wait_for(active)

    # Recreate host controls and reopen identical history/path. Replay rebuilds
    # phase one, then the fresh phase two implementation owns the live surface.
    active = asyncio.Event()
    finish = asyncio.Event()
    first_phase_exited = asyncio.Event()
    between_phases = asyncio.Event()
    async with Workflow("resource-phases", workflow, storage=history) as resumed:
        await wait_for(first_phase_exited)
        # Resource streams intentionally hold publication until replay catches
        # up, so do not wait for the historical empty phase on reconstruction.
        between_phases.set()
        await wait_for(active)
        async with resumed.resource_stream(["operator"]) as stream:
            current = await snapshot_matching(
                stream, lambda view: ("operator", "phase.run") in view.actions
            )
            assert current.actions == [("operator", "phase.run")]
        # Internal workflow invocation produces the current implementation's
        # result; no external invocation request is added to the replay history.
        finish.set()
        await asyncio.wait_for(resumed, timeout=3)
    assert internal_results == ["first-result", "second-result", "first-result", "second-result"]
    assert invocations == ["first", "second", "first", "second"]


@pytest.mark.asyncio
async def test_caught_exception_cleans_resource_members_and_later_phase_works():
    # Scenario RE09: a caught exception exits a resource scope, withdrawing its
    # state and actions; a later resource phase can register and use the same names.
    entered = asyncio.Event()
    exception_handled = asyncio.Event()
    allow_later = asyncio.Event()
    later_active = asyncio.Event()
    finish = asyncio.Event()
    complete = asyncio.Event()

    class Temporary(Resource):
        def __init__(self):
            super().__init__("worker", "job")
            self.progress = State("worker", "progress", 1)

        @action
        async def run(self):
            return "temporary"

    class Later(Resource):
        def __init__(self):
            super().__init__("worker", "later")
            self.progress = State("worker", "progress", 2)

        @action
        async def run(self):
            return "later"

    async def workflow():
        try:
            async with Temporary():
                entered.set()
                raise ValueError("caught in workflow")
        except ValueError:
            exception_handled.set()
        await allow_later.wait()
        async with Later() as later:
            later_active.set()
            await finish.wait()
        await complete.wait()

    async with Workflow("resource-exception-cleanup", workflow) as running:
        async with running.resource_stream(["worker"]) as stream:
            await wait_for(entered)
            await wait_for(exception_handled)
            # Hold the next phase until cleanup is observable; this prevents
            # its same-named state from masking a missing withdrawal.
            removed_after_exception = await snapshot_matching(
                stream, lambda view: not view.actions and not view.state
            )
            assert removed_after_exception.actions == []
            assert removed_after_exception.state == []
            allow_later.set()
            current = await snapshot_matching(
                stream, lambda view: ("worker", "later.run") in view.actions
            )
            assert current.actions == [("worker", "later.run")]
            assert current.state == [("worker", "progress", 2)]
            with pytest.raises(Exception):
                await running.invoke_action("worker", "job.run")
            assert await running.invoke_action("worker", "later.run") == "later"
            finish.set()
            removed = await snapshot_matching(stream, lambda view: not view.actions and not view.state)
            assert removed.actions == []
            assert removed.state == []
            complete.set()
        await asyncio.wait_for(running, timeout=3)
    assert later_active.is_set()

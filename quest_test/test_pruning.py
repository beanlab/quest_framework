"""Public replay regressions for resource-scoped external invocations."""

import asyncio

import pytest

from quest import Action, ListHistory, Queue, State, Workflow, step, task


async def advertised(workflow, name):
    async with workflow.resource_stream([None]) as stream:
        while True:
            view = await asyncio.wait_for(anext(stream), 3)
            if (None, name) in view.actions:
                return


@pytest.mark.asyncio
async def test_obsolete_invocation_descendants_and_reused_name_replay():
    # Scenario: two completed phases reuse action/queue names. Their invocations
    # have nested effects and managed descendants, all of which must disappear
    # together while the completed phase outcomes remain available on replay.
    history = ListHistory()
    effects, bodies = [], []
    reached, finish = asyncio.Event(), asyncio.Event()

    @step
    async def effect(value):
        effects.append(value)
        # This separate completed scope owns another obsolete lifetime. It
        # must join the union before the enclosing invocation is classified.
        async with State(None, "temporary", value) as temporary:
            return await temporary.get()

    @task
    async def child(queue, value):
        bodies.append(value)
        await queue.put(await effect(value))

    @step
    async def phase():
        async with Queue(None, "done") as queue:
            async def accept(value):
                await child(queue, value)
                return value

            async with Action(None, "accept", accept):
                return await queue.get()

    async def service():
        values = [await phase(), await phase()]
        reached.set()
        await finish.wait()
        return values

    async with Workflow("prune-reuse", service, storage=history) as running:
        for value in ("one", "two"):
            await advertised(running, "accept")
            assert await asyncio.wait_for(running.invoke_action(None, "accept", value), 3) == value
        await asyncio.wait_for(reached.wait(), 3)

    # Fresh host gates, same durable path: neither removed invocation is retried.
    reached, finish = asyncio.Event(), asyncio.Event()
    async with Workflow("prune-reuse", service, storage=history) as resumed:
        await asyncio.wait_for(reached.wait(), 3)
        finish.set()
        assert await asyncio.wait_for(resumed, 3) == ["one", "two"]
    assert effects == ["one", "two"]
    assert bodies == ["one", "two"]


@pytest.mark.asyncio
async def test_interleaved_external_sibling_with_prefix_colliding_name_survives():
    # Scenario: foo is obsolete, but foo_bar is an independent invocation on
    # outside-owned resources, recorded inside foo's step interval. Deleting
    # foo must not delete the dispatcher or its prefix-colliding sibling.
    history = ListHistory()
    entered, release = asyncio.Event(), asyncio.Event()
    reached, finish = asyncio.Event(), asyncio.Event()
    bodies = []

    @step
    async def phase():
        async with Queue(None, "local") as queue:
            async def foo():
                bodies.append("foo")
                entered.set()
                await release.wait()
                await queue.put("done")

            async with Action(None, "foo", foo):
                return await queue.get()

    async def service():
        async with State(None, "outside", 0) as state:
            async def foo_bar():
                bodies.append("foo_bar")
                await state.set(9)

            async with Action(None, "foo_bar", foo_bar):
                assert await phase() == "done"
                reached.set()
                await finish.wait()
                return await state.get()

    async with Workflow("prune-siblings", service, storage=history) as running:
        await advertised(running, "foo")
        pending = running.invoke_action(None, "foo")
        await asyncio.wait_for(entered.wait(), 3)
        await asyncio.wait_for(running.invoke_action(None, "foo_bar"), 3)
        release.set()
        await asyncio.wait_for(pending, 3)
        await asyncio.wait_for(reached.wait(), 3)

    entered, release = asyncio.Event(), asyncio.Event()
    reached, finish = asyncio.Event(), asyncio.Event()
    async with Workflow("prune-siblings", service, storage=history) as resumed:
        await asyncio.wait_for(reached.wait(), 3)
        finish.set()
        assert await asyncio.wait_for(resumed, 3) == 9
    assert bodies == ["foo", "foo_bar", "foo_bar"]


@pytest.mark.asyncio
@pytest.mark.parametrize("mixed", [False, True], ids=["continuing", "mixed-author-error"])
async def test_invocation_resource_dependencies_are_classified_before_mutation(mixed):
    # Scenario: an action updates an outside-owned state through a descendant.
    # When the action is also scoped to a completed step this is an authoring
    # error; otherwise the whole invocation must replay to reconstruct the state.
    history = ListHistory()
    reached, finish = asyncio.Event(), asyncio.Event()
    effects, bodies = [], []

    @step
    async def effect():
        effects.append("once")

    @task
    async def update(state, queue):
        bodies.append("update")
        await effect()
        await state.set(7)
        await queue.put("accepted")

    async def serve(state):
        async with Queue(None, "done") as queue:
            async def accept():
                await update(state, queue)

            async with Action(None, "accept", accept):
                assert await queue.get() == "accepted"

    scoped = step(serve)

    async def service():
        async with State(None, "value", 0) as state:
            await (scoped(state) if mixed else serve(state))
            reached.set()
            await finish.wait()
            return await state.get()

    async with Workflow("prune-dependencies", service, storage=history) as running:
        await advertised(running, "accept")
        await asyncio.wait_for(running.invoke_action(None, "accept"), 3)
        await asyncio.wait_for(reached.wait(), 3)

    reached, finish = asyncio.Event(), asyncio.Event()
    if mixed:
        # Repeated rejected opens must leave the original history intact.
        before = history.snapshot()
        for _ in range(2):
            with pytest.raises(ValueError, match="Workflow-authoring error:.*obsolete resources.*continuing resources"):
                async with Workflow("prune-dependencies", service, storage=history):
                    pytest.fail("mixed invocation was accepted")
            assert history.snapshot() == before
        assert bodies == ["update"]
    else:
        async with Workflow("prune-dependencies", service, storage=history) as resumed:
            await asyncio.wait_for(reached.wait(), 3)
            finish.set()
            assert await asyncio.wait_for(resumed, 3) == 7
        assert bodies == ["update", "update"]
    assert effects == ["once"]

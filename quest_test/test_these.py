import asyncio

import pytest

from quest import ListHistory, Queue, Resource, State, Workflow, action, these
from testing_utils import snapshot_matching, wait_for


class GroupResource(Resource):
    def __init__(self, name):
        super().__init__(None, name)

    @action
    async def identify(self):
        return self.name


@pytest.mark.asyncio
@pytest.mark.parametrize("collection_kind", ["list", "dict", "generator"])
async def test_these_enters_resource_collections_and_withdraws_them(collection_kind):
    # TH01: grouped list, mapping, and generator inputs expose real resources
    # together. The host observes their active surface and then their withdrawal.
    entered = asyncio.Event()
    finish = asyncio.Event()
    exited = asyncio.Event()
    allow_complete = asyncio.Event()
    resources = [GroupResource("first"), GroupResource("second")]

    if collection_kind == "list":
        collection = resources
    elif collection_kind == "dict":
        collection = {"left": resources[0], "right": resources[1]}
    else:
        collection = (resource for resource in resources)

    async def workflow():
        async with these(collection) as group:
            # TH02: ordinary Resource values remain associated with their input
            # mapping keys or list/generator positions in the bound group.
            if collection_kind == "dict":
                assert group["left"] is resources[0]
                assert group["right"] is resources[1]
            else:
                assert group[0] is resources[0]
                assert group[1] is resources[1]
            entered.set()
            await finish.wait()
        exited.set()
        await allow_complete.wait()

    async with Workflow(f"these-collections-{collection_kind}", workflow) as running:
        async with running.resource_stream([None]) as stream:
            active = await snapshot_matching(
                stream,
                lambda view: set(view.actions)
                == {(None, "first.identify"), (None, "second.identify")},
            )
            assert set(active.actions) == {
                (None, "first.identify"),
                (None, "second.identify"),
            }
            await wait_for(entered)
            finish.set()
            await wait_for(exited)
            withdrawn = await snapshot_matching(
                stream, lambda view: not view.actions and not view.state
            )
            assert withdrawn.actions == []
            assert withdrawn.state == []
            allow_complete.set()
        await asyncio.wait_for(running, timeout=3)


@pytest.mark.asyncio
async def test_these_dynamic_addition_is_active_until_group_exit():
    # TH04: enter the initial member, add a second real resource to the active
    # list group, and observe that addition before allowing the group to exit.
    added = asyncio.Event()
    finish = asyncio.Event()
    exited = asyncio.Event()
    allow_complete = asyncio.Event()
    group = [GroupResource("initial")]

    async def workflow():
        async with these(group) as active_group:
            await active_group.add(GroupResource("added"))
            added.set()
            await finish.wait()
        exited.set()
        await allow_complete.wait()

    async with Workflow("these-dynamic-addition", workflow) as running:
        async with running.resource_stream([None]) as stream:
            current = await snapshot_matching(
                stream,
                lambda view: set(view.actions)
                == {(None, "initial.identify"), (None, "added.identify")},
            )
            assert set(current.actions) == {
                (None, "initial.identify"),
                (None, "added.identify"),
            }
            await wait_for(added)
            finish.set()
            await wait_for(exited)
            withdrawn = await snapshot_matching(
                stream, lambda view: not view.actions and not view.state
            )
            assert withdrawn.actions == []
            allow_complete.set()
        await asyncio.wait_for(running, timeout=3)


@pytest.mark.asyncio
async def test_these_nested_groups_cleanup_after_caught_exception():
    # TH05-TH06: nested representative groups enter real resources, then a
    # caught workflow exception unwinds the scopes. The host verifies no grouped
    # actions remain after the exception is handled.
    entered = asyncio.Event()
    raise_error = asyncio.Event()
    handled = asyncio.Event()
    allow_complete = asyncio.Event()

    async def workflow():
        try:
            async with these([GroupResource("outer")]):
                async with these({"inner": GroupResource("inner")}):
                    entered.set()
                    await raise_error.wait()
                    raise ValueError("leave grouped scopes")
        except ValueError:
            handled.set()
        await allow_complete.wait()

    async with Workflow("these-nested-exception", workflow) as running:
        async with running.resource_stream([None]) as stream:
            active = await snapshot_matching(
                stream,
                lambda view: set(view.actions)
                == {(None, "outer.identify"), (None, "inner.identify")},
            )
            assert set(active.actions) == {
                (None, "outer.identify"),
                (None, "inner.identify"),
            }
            await wait_for(entered)
            raise_error.set()
            await wait_for(handled)
            removed = await snapshot_matching(
                stream, lambda view: not view.actions and not view.state
            )
            assert removed.actions == []
            assert removed.state == []
            allow_complete.set()
        await asyncio.wait_for(running, timeout=3)


@pytest.mark.asyncio
@pytest.mark.parametrize("collection_kind", ["list", "dict", "generator"])
async def test_these_preserves_ordinary_values_in_mixed_resource_groups(collection_kind):
    # TH03: mixed groups enter only their real Quest resources while retaining
    # ordinary immutable and mutable metadata, including mutable object identity.
    entered = asyncio.Event()
    finish = asyncio.Event()
    exited = asyncio.Event()
    allow_complete = asyncio.Event()
    label = "workflow metadata"
    mutable_metadata = {"tags": ["initial"]}

    async def workflow():
        # Construct actual Quest resources in workflow execution, then mix them
        # with ordinary metadata in the selected supported collection shape.
        state = State(None, "mixed.status", "ready")
        queue = Queue(None, "mixed.inbox")
        if collection_kind == "dict":
            collection = {
                "label": label,
                "metadata": mutable_metadata,
                "status": state,
                "inbox": queue,
            }
        else:
            values = [label, mutable_metadata, state, queue]
            collection = values if collection_kind == "list" else (value for value in values)

        async with these(collection) as group:
            # Ordinary members remain available unchanged; resource members are
            # still usable in-scope through their original key/position.
            if collection_kind == "dict":
                assert group["label"] == label
                assert group["metadata"] is mutable_metadata
                assert group["status"] is state
                assert group["inbox"] is queue
                assert await group["status"].get() == "ready"
            else:
                assert group[0] == label
                assert group[1] is mutable_metadata
                assert group[2] is state
                assert group[3] is queue
                assert await group[2].get() == "ready"
            entered.set()
            await finish.wait()
        exited.set()
        await allow_complete.wait()

    async with Workflow(f"these-mixed-{collection_kind}", workflow) as running:
        async with running.resource_stream([None]) as stream:
            active = await snapshot_matching(
                stream,
                lambda view: view.state == [(None, "mixed.status", "ready")]
                and (None, "mixed.inbox.put") in view.actions,
            )
            assert active.state == [(None, "mixed.status", "ready")]
            assert active.actions == [(None, "mixed.inbox.put")]
            await wait_for(entered)
            finish.set()
            await wait_for(exited)
            withdrawn = await snapshot_matching(
                stream, lambda view: not view.actions and not view.state
            )
            assert withdrawn.actions == []
            assert withdrawn.state == []
            allow_complete.set()
        await asyncio.wait_for(running, timeout=3)


@pytest.mark.asyncio
@pytest.mark.parametrize("collection", [[], {}, ()])
async def test_these_empty_collections_are_valid_scopes(collection):
    # TH03: empty list, mapping, and iterable groups enter and exit without
    # publishing resources; a host gate keeps the workflow alive for observation.
    entered = asyncio.Event()
    finish = asyncio.Event()

    async def workflow():
        async with these(collection):
            entered.set()
            await finish.wait()

    async with Workflow("these-empty", workflow) as running:
        async with running.resource_stream([None]) as stream:
            empty = await snapshot_matching(
                stream, lambda view: not view.actions and not view.state
            )
            assert empty.actions == []
            assert empty.state == []
            await wait_for(entered)
            finish.set()
        await asyncio.wait_for(running, timeout=3)


@pytest.mark.asyncio
async def test_these_generated_group_with_dynamic_addition_replays_active_surface():
    # TH07: deterministic ordinary code rebuilds a generated group and adds a
    # member on each attempt. After suspension, fresh resources and host gates
    # follow the same path; the replayed group exposes its full current surface.
    history = ListHistory()
    reached = asyncio.Event()
    release = asyncio.Event()

    async def workflow():
        group = [GroupResource("generated-a"), GroupResource("generated-b")]
        async with these(group) as active_group:
            await active_group.add(GroupResource("generated-c"))
            reached.set()
            await release.wait()

    async with Workflow("these-generated-replay", workflow, storage=history):
        await wait_for(reached)

    # Recreate host synchronization and workflow-owned resources; keep the
    # recorded path identical and hold replay at the same post-addition point.
    reached = asyncio.Event()
    release = asyncio.Event()
    async with Workflow("these-generated-replay", workflow, storage=history) as resumed:
        await wait_for(reached)
        async with resumed.resource_stream([None]) as stream:
            current = await snapshot_matching(
                stream,
                lambda view: set(view.actions)
                == {
                    (None, "generated-a.identify"),
                    (None, "generated-b.identify"),
                    (None, "generated-c.identify"),
                },
            )
            assert set(current.actions) == {
                (None, "generated-a.identify"),
                (None, "generated-b.identify"),
                (None, "generated-c.identify"),
            }
        release.set()
        await asyncio.wait_for(resumed, timeout=3)

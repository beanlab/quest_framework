import asyncio

import pytest

from quest import Action, DuplicateAliasException, InMemoryKeyValueStore, Queue, alias
from testing_utils import in_memory_manager, snapshot_matching, wait_for


TIMEOUT = 4


def manager_factory(storage, namespace, workflows):
    return in_memory_manager(storage, namespace, workflows)


@pytest.fixture
def memory_storage():
    return InMemoryKeyValueStore()


async def wait_for_cleanup(manager, workflow_id):
    async def cleaned_up():
        while manager.has_workflow(workflow_id):
            await asyncio.sleep(0.01)
    await asyncio.wait_for(cleaned_up(), TIMEOUT)


async def visible(manager, workflow_id, identity, predicate):
    async with manager.resource_stream(workflow_id, [identity]) as stream:
        return await snapshot_matching(stream, predicate, timeout=TIMEOUT)


@pytest.mark.asyncio
async def test_alias_routes_streams_and_actions_without_replacing_canonical_id(memory_storage):
    # Scenario AL01: an alias exposes the same active queue as the canonical
    # workflow ID; the host observes and submits through both routes.
    ready = asyncio.Event()
    finish = asyncio.Event()
    received = []
    receipts = asyncio.Queue()

    async def flow():
        async with alias("external-thread"):
            async with Queue(None, "inbox") as inbox:
                ready.set()
                received.append(await inbox.get())
                receipts.put_nowait(received[-1])
                received.append(await inbox.get())
                receipts.put_nowait(received[-1])
                await finish.wait()

    async with manager_factory(memory_storage, "al01", {"flow": flow}) as manager:
        await manager.start_workflow("canonical", "flow")
        await wait_for(ready, TIMEOUT)
        for route in ("canonical", "external-thread"):
            view = await visible(manager, route, None, lambda v: (None, "inbox.put") in v.actions)
            assert view.actions == [(None, "inbox.put")]
        await asyncio.wait_for(manager.invoke_action("external-thread", None, "inbox.put", "alias"), TIMEOUT)
        await asyncio.wait_for(manager.invoke_action("canonical", None, "inbox.put", "canonical"), TIMEOUT)
        assert await asyncio.wait_for(receipts.get(), TIMEOUT) == "alias"
        assert await asyncio.wait_for(receipts.get(), TIMEOUT) == "canonical"
        finish.set()
        await wait_for_cleanup(manager, "canonical")
    assert received == ["alias", "canonical"]


@pytest.mark.asyncio
async def test_alias_withdrawal_on_normal_and_caught_exception_releases_name(memory_storage):
    # Scenario AL02: both normal and handled-exception exits withdraw the alias
    # without ending workflow one; workflow two can subsequently claim that name.
    first_entered = asyncio.Event()
    first_normal_exit = asyncio.Event()
    exception_scope_exited = asyncio.Event()
    second_entered = asyncio.Event()
    finish = asyncio.Event()

    async def first():
        async with alias("reusable"):
            first_entered.set()
            await first_normal_exit.wait()
        try:
            async with alias("reusable"):
                raise ValueError("leave alias scope")
        except ValueError:
            pass
        exception_scope_exited.set()
        await finish.wait()

    async def second():
        async with alias("reusable"):
            second_entered.set()
            await finish.wait()

    async with manager_factory(memory_storage, "al02", {"first": first, "second": second}) as manager:
        # Host phases: release the first scope, verify withdrawal, then let the second claim it.
        await manager.start_workflow("first", "first")
        await wait_for(first_entered, TIMEOUT)
        await visible(manager, "reusable", None, lambda _: True)
        first_normal_exit.set()
        await wait_for(exception_scope_exited, TIMEOUT)
        with pytest.raises(ValueError):
            manager.resource_stream("reusable", [None])
        assert manager.has_workflow("first")
        await manager.start_workflow("second", "second")
        await wait_for(second_entered, TIMEOUT)
        await visible(manager, "reusable", None, lambda _: True)
        finish.set()
        await wait_for_cleanup(manager, "first")
        await wait_for_cleanup(manager, "second")


@pytest.mark.asyncio
async def test_alias_conflict_rejects_second_registration_without_hijacking_routes(memory_storage):
    # Scenario AL03: the first registration owns a live alias; the second
    # workflow observes rejection and both workflows remain canonically usable.
    first_entered = asyncio.Event()
    second_rejected = asyncio.Event()
    finish = asyncio.Event()
    calls = []

    async def first():
        async with alias("contended"):
            async with Action(None, "who", lambda: _record(calls, "first")):
                first_entered.set()
                await finish.wait()

    async def second():
        await first_entered.wait()
        try:
            async with alias("contended"):
                raise AssertionError("conflicting alias registration unexpectedly succeeded")
        except DuplicateAliasException as error:
            assert 'contended' in str(error) and 'already exists' in str(error)
            second_rejected.set()
        async with Action(None, "who", lambda: _record(calls, "second")):
            await finish.wait()

    async with manager_factory(memory_storage, "al03", {"first": first, "second": second}) as manager:
        await manager.start_workflow("canonical-one", "first")
        await manager.start_workflow("canonical-two", "second")
        await wait_for(second_rejected, TIMEOUT)
        assert await asyncio.wait_for(manager.invoke_action("canonical-one", None, "who"), TIMEOUT) == "first"
        assert await asyncio.wait_for(manager.invoke_action("canonical-two", None, "who"), TIMEOUT) == "second"
        assert await asyncio.wait_for(manager.invoke_action("contended", None, "who"), TIMEOUT) == "first"
        finish.set()
        await wait_for_cleanup(manager, "canonical-one")
        await wait_for_cleanup(manager, "canonical-two")
    assert calls == ["first", "second", "first"]


async def _record(calls, value):
    calls.append(value)
    return value


@pytest.mark.asyncio
async def test_withdrawing_one_alias_keeps_other_aliases_and_canonical_route(memory_storage):
    # Scenario AL04: two nested aliases route to one workflow concurrently;
    # ending the inner scope removes only that alias, preserving the outer route.
    aliases_entered = asyncio.Event()
    end_inner = asyncio.Event()
    inner_exited = asyncio.Event()
    finish = asyncio.Event()
    calls = []

    async def flow():
        async with alias("one"):
            async with Action(None, "ping", lambda value: _record(calls, value)):
                async with alias("two"):
                    aliases_entered.set()
                    await end_inner.wait()
                inner_exited.set()
                await finish.wait()

    async with manager_factory(memory_storage, "al04", {"flow": flow}) as manager:
        await manager.start_workflow("canonical", "flow")
        await wait_for(aliases_entered, TIMEOUT)
        # Both aliases are simultaneously live, then only the nested alias exits.
        await visible(manager, "one", None, lambda v: (None, "ping") in v.actions)
        await visible(manager, "two", None, lambda v: (None, "ping") in v.actions)
        end_inner.set()
        await wait_for(inner_exited, TIMEOUT)
        with pytest.raises(ValueError):
            manager.resource_stream("two", [None])
        for route in ("canonical", "one"):
            await visible(manager, route, None, lambda v: (None, "ping") in v.actions)
            assert await asyncio.wait_for(manager.invoke_action(route, None, "ping", route), TIMEOUT) == route
        finish.set()
        await wait_for_cleanup(manager, "canonical")
    assert calls == ["canonical", "one"]


@pytest.mark.asyncio
async def test_graceful_manager_restart_reconstructs_only_active_alias_scopes(memory_storage):
    # Scenario AL05: graceful manager shutdown suspends two workflows; a fresh manager
    # and history factory replay over shared memory storage, rebuilding only the active scope.
    entered_active = asyncio.Event()
    ended_scope = asyncio.Event()
    keep_active = asyncio.Event()

    async def flow():
        async with alias("live-alias"):
            entered_active.set()
            await keep_active.wait()

    async def ended():
        async with alias("ended-alias"):
            pass
        ended_scope.set()
        await keep_active.wait()

    workflows = {"flow": flow, "ended": ended}
    async with manager_factory(memory_storage, "al05", workflows) as manager:
        await manager.start_workflow("active", "flow")
        await wait_for(entered_active, TIMEOUT)
        await manager.start_workflow("ended", "ended")
        await wait_for(ended_scope, TIMEOUT)
        with pytest.raises(ValueError):
            manager.resource_stream("ended-alias", [None])

    entered_active = asyncio.Event()
    ended_scope = asyncio.Event()
    keep_active = asyncio.Event()
    async with manager_factory(memory_storage, "al05", workflows) as resumed:
        await wait_for(entered_active, TIMEOUT)
        with pytest.raises(ValueError):
            resumed.resource_stream("ended-alias", [None])
        await visible(resumed, "live-alias", None, lambda _: True)
        keep_active.set()
        await wait_for_cleanup(resumed, "active")
        await wait_for_cleanup(resumed, "ended")


@pytest.mark.asyncio
async def test_alias_routing_does_not_grant_resource_identity(memory_storage):
    # Scenario AL06/ID04: the alias locates the workflow, but only the explicitly
    # authorized resource identity can invoke its action; equal routing text is
    # not implicitly added to that caller's identity scope.
    ready = asyncio.Event()
    finish = asyncio.Event()
    calls = []

    async def flow():
        async with alias("thread-identity"):
            async with Action("authorized", "private", lambda: _record(calls, "ok")):
                ready.set()
                await finish.wait()

    async with manager_factory(memory_storage, "al06", {"flow": flow}) as manager:
        await manager.start_workflow("canonical", "flow")
        await wait_for(ready, TIMEOUT)
        with pytest.raises(Exception) as rejection:
            await asyncio.wait_for(manager.invoke_action("thread-identity", "thread-identity", "private"), TIMEOUT)
        assert not isinstance(rejection.value, asyncio.TimeoutError)
        assert await asyncio.wait_for(manager.invoke_action("thread-identity", "authorized", "private"), TIMEOUT) == "ok"
        finish.set()
        await wait_for_cleanup(manager, "canonical")
    assert calls == ["ok"]


@pytest.mark.asyncio
async def test_aliases_and_canonical_workflow_ids_cannot_shadow_each_other(memory_storage):
    # Scenario AL07: an alias cannot claim an existing canonical ID, and a
    # workflow start cannot claim a name currently reserved by an alias.
    ready = asyncio.Event()
    finish = asyncio.Event()

    async def owner():
        async with alias("reserved"):
            ready.set()
            await finish.wait()

    async def other():
        await finish.wait()

    async with manager_factory(memory_storage, "al07", {"owner": owner, "other": other}) as manager:
        await manager.start_workflow("canonical", "owner")
        await wait_for(ready, TIMEOUT)
        with pytest.raises(DuplicateAliasException):
            await manager.register_alias("canonical", "canonical")
        with pytest.raises(ValueError):
            await manager.start_workflow("reserved", "other")
        assert manager.has_workflow("canonical")
        assert manager.has_workflow("reserved")
        finish.set()
        await wait_for_cleanup(manager, "canonical")


@pytest.mark.asyncio
async def test_cancel_through_alias_waits_for_cleanup_and_releases_all_routes(memory_storage):
    # Scenario AL08: alias cancellation reaches the canonical workflow, waits
    # for asynchronous author cleanup, and frees both scoped and direct aliases.
    ready, entered_cleanup, release_cleanup, cleaned = (asyncio.Event() for _ in range(4))

    async def flow():
        async with alias("scoped"):
            ready.set()
            try:
                await asyncio.Event().wait()
            finally:
                entered_cleanup.set()
                await release_cleanup.wait()
                cleaned.set()

    async with manager_factory(memory_storage, "al08", {"flow": flow}) as manager:
        await manager.start_workflow("canonical", "flow")
        await wait_for(ready, TIMEOUT)
        await manager.register_alias("direct", "canonical")
        cancellation = asyncio.create_task(manager.cancel_workflow("scoped"))
        try:
            await wait_for(entered_cleanup, TIMEOUT)
            assert not cancellation.done()
            release_cleanup.set()
            await asyncio.wait_for(asyncio.shield(cancellation), TIMEOUT)
            assert cleaned.is_set()
            for route in ("canonical", "scoped", "direct"):
                assert not manager.has_workflow(route)
                with pytest.raises(ValueError):
                    manager.resource_stream(route, [None])
            assert await memory_storage.items() == []
            # Direct aliases cannot outlive their target, even without a scope.
            with pytest.raises(ValueError):
                await manager.register_alias("orphan", "canonical")
            assert not manager.has_workflow("orphan")
            await manager.deregister_alias("direct")
        finally:
            release_cleanup.set()
            await asyncio.wait_for(asyncio.gather(cancellation, return_exceptions=True), TIMEOUT)

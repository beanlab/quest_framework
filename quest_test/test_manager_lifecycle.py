"""In-process WorkflowManager lifecycle and ListHistory replay behavior."""

import asyncio
from contextlib import asynccontextmanager

import pytest

from quest import InMemoryKeyValueStore, ListHistory, NoOpSerializer, WorkflowManager


class CoordinatedKV:
    """Narrow coordination adapter around Quest's official memory store."""

    def __init__(self, values=None):
        self.store = InMemoryKeyValueStore()
        self.initial = dict(values or {})
        self.put_started = None
        self.put_release = None
        self.removed = {}

    async def initialize(self):
        for key, value in self.initial.items():
            await self.store.put(key, value)
        self.initial.clear()

    async def items(self):
        return await self.store.items()

    async def has_key(self, key):
        return await self.store.has_key(key)

    async def put(self, key, value):
        if self.put_started is not None:
            self.put_started.set()
        if self.put_release is not None:
            await self.put_release.wait()
        await self.store.put(key, value)

    async def remove(self, key):
        await self.store.remove(key)
        if key in self.removed:
            self.removed[key].set()

    def removal_event(self, key):
        return self.removed.setdefault(key, asyncio.Event())


class Histories:
    """Retain ephemeral histories across manager instances in this process."""

    def __init__(self):
        self.values = {}

    def __call__(self, workflow_id):
        if workflow_id not in self.values:
            self.values[workflow_id] = ListHistory()
        return self.values[workflow_id]


@asynccontextmanager
async def manager(kv, histories, workflows):
    await kv.initialize()
    instance = WorkflowManager(
        lambda workflow_type: workflows[workflow_type], histories, kv, NoOpSerializer()
    )
    async with instance:
        yield instance


@pytest.mark.asyncio
async def test_success_and_failure_automatically_remove_registration_and_history():
    # Scenario: successful and failed workflows are cleaned up by their manager
    # monitors; this checks in-process lifecycle behavior, not durable storage.
    kv, histories = CoordinatedKV(), Histories()
    done = {key: asyncio.Event() for key in ("success", "failure")}
    executions = []

    async def success():
        executions.append("success")
        done["success"].set()
        return "not retained"

    async def failure():
        done["failure"].set()
        raise ValueError("author-owned failure")

    async with manager(kv, histories, {"success": success, "failure": failure}) as mgr:
        for workflow_id in ("ok", "bad"):
            kv.removal_event(workflow_id)
        await mgr.start_workflow("ok", "success")
        await mgr.start_workflow("bad", "failure")
        await asyncio.wait_for(asyncio.gather(*(event.wait() for event in done.values())), 3)
        await asyncio.wait_for(
            asyncio.gather(kv.removal_event("ok").wait(), kv.removal_event("bad").wait()), 3
        )
        assert not await kv.has_key("ok")
        assert not await kv.has_key("bad")
        assert histories.values["ok"].snapshot() == ()
        assert histories.values["bad"].snapshot() == ()

        # Once cleanup releases an ID, it can be registered and run again.
        kv.removed["ok"] = asyncio.Event()
        await mgr.start_workflow("ok", "success")
        await asyncio.wait_for(kv.removal_event("ok").wait(), 3)
        assert executions == ["success", "success"]
        assert histories.values["ok"].snapshot() == ()


@pytest.mark.asyncio
async def test_cancel_waits_for_async_workflow_cleanup_and_clears_data():
    # Scenario: cancellation persists its tombstone before the workflow's
    # asynchronous finally block; the call returns only after that cleanup ends.
    kv, histories = CoordinatedKV(), Histories()
    started, entered_cleanup, release_cleanup, finished = (asyncio.Event() for _ in range(4))

    async def held_work():
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            entered_cleanup.set()
            await release_cleanup.wait()
            finished.set()

    async with manager(kv, histories, {"held": held_work}) as mgr:
        cancel = None
        try:
            await mgr.start_workflow("cancel-me", "held")
            await asyncio.wait_for(started.wait(), 3)
            cancel = asyncio.create_task(mgr.cancel_workflow("cancel-me"))
            await asyncio.wait_for(entered_cleanup.wait(), 3)
            assert dict(await kv.items())["cancel-me"] == (None, None, None)
            assert not cancel.done()
            release_cleanup.set()
            await asyncio.wait_for(cancel, 3)
            assert finished.is_set()
            assert not await kv.has_key("cancel-me")
            assert histories.values["cancel-me"].snapshot() == ()
        finally:
            # Never leave user cleanup or the spawned cancellation task blocked.
            release_cleanup.set()
            if cancel is not None:
                await asyncio.wait_for(asyncio.gather(cancel, return_exceptions=True), 3)


@pytest.mark.asyncio
async def test_suspension_preserves_registration_and_restart_resumes_work():
    # Scenario: graceful manager shutdown suspends unfinished execution; a new
    # manager in this process reuses InMemoryKeyValueStore/ListHistory and replays its work.
    kv, histories = CoordinatedKV(), Histories()
    release, ready = asyncio.Event(), asyncio.Event()
    effects = []

    async def resumable(message, *, suffix):
        effects.append(message + suffix)
        ready.set()
        await release.wait()
        return "finished"

    async with manager(kv, histories, {"flow": resumable}) as first:
        await first.start_workflow("restart", "flow", "enter", suffix="ed")
        await asyncio.wait_for(ready.wait(), 3)
    assert dict(await kv.items())["restart"][0] == "flow"

    async with manager(kv, histories, {"flow": resumable}) as resumed:
        # Replay reruns ordinary workflow code, while retained ListHistory
        # supplies completed Quest outcomes; this is not crash recovery.
        release.set()
        await asyncio.wait_for(kv.removal_event("restart").wait(), 3)
        assert not await kv.has_key("restart")
        assert effects == ["entered", "entered"]


@pytest.mark.asyncio
async def test_concurrent_duplicate_starts_serialize_registration_before_execution():
    # Scenario: a yielding in-process KV write exposes concurrent start races;
    # registration is serialized before either accepted workflow can execute.
    kv, histories = CoordinatedKV(), Histories()
    kv.put_started, kv.put_release = asyncio.Event(), asyncio.Event()
    executions = []

    async def flow():
        executions.append("ran")

    async with manager(kv, histories, {"flow": flow}) as mgr:
        first = second = None
        second_entered = asyncio.Event()

        async def competing_start():
            second_entered.set()
            await mgr.start_workflow("same", "flow")

        try:
            first = asyncio.create_task(mgr.start_workflow("same", "flow"))
            await asyncio.wait_for(kv.put_started.wait(), 3)
            assert executions == []  # execution follows the registration write
            second = asyncio.create_task(competing_start())
            await asyncio.wait_for(second_entered.wait(), 3)
            assert not second.done()
            kv.put_release.set()
            await asyncio.wait_for(first, 3)
            with pytest.raises(ValueError, match="already in use"):
                await asyncio.wait_for(second, 3)
            await asyncio.wait_for(kv.removal_event("same").wait(), 3)
            assert executions == ["ran"]
            assert not await kv.has_key("same")
        finally:
            # Release a blocked registration and observe both host-created tasks.
            kv.put_release.set()
            tasks = [task for task in (first, second) if task is not None]
            if tasks:
                await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 3)


@pytest.mark.asyncio
async def test_startup_completes_tombstone_cleanup_before_returning():
    # Scenario: startup clears an in-process cancellation tombstone and its
    # ephemeral history before returning, without executing the old workflow.
    kv = CoordinatedKV({"stale": (None, None, None)})
    histories = Histories()
    await histories("stale").apply(append=("old",))
    executions = []

    async def should_not_run():
        executions.append("ran")

    async with manager(kv, histories, {"flow": should_not_run}):
        assert not await kv.has_key("stale")
        assert histories.values["stale"].snapshot() == ()
        assert executions == []


@pytest.mark.asyncio
async def test_shutdown_drains_all_monitors_when_one_cleanup_fails():
    # Scenario: a terminal monitor's injected history-cleanup error must not
    # prevent shutdown from waiting for another workflow's async-finally cleanup.
    kv, histories = CoordinatedKV(), Histories()
    reached = {key: asyncio.Event() for key in ("bad", "pending")}
    pending_gate = asyncio.Event()
    cleanup_failed = asyncio.Event()
    pending_cleanup_entered = asyncio.Event()
    release_pending_cleanup = asyncio.Event()
    pending_cleanup_finished = asyncio.Event()

    class FailingHistory:
        """Narrow adapter injecting only the awkward history-clear failure."""

        def __init__(self, wrapped):
            self.wrapped = wrapped

        async def load(self):
            await self.wrapped.load()

        def snapshot(self):
            return self.wrapped.snapshot()

        async def apply(self, **kwargs):
            return await self.wrapped.apply(**kwargs)

        async def clear(self):
            cleanup_failed.set()
            raise OSError("injected cleanup failure")

    def history_for(wid):
        history = histories(wid)
        return FailingHistory(history) if wid == "bad" else history

    async def fail():
        reached["bad"].set()
        raise RuntimeError("workflow failure consumed by manager")

    async def wait():
        reached["pending"].set()
        try:
            await pending_gate.wait()
        finally:
            # This witness is separate from the manager monitor: shutdown must
            # await the workflow task's finally block even after its peer errors.
            pending_cleanup_entered.set()
            await release_pending_cleanup.wait()
            pending_cleanup_finished.set()

    mgr = WorkflowManager(
        lambda workflow_type: {"bad": fail, "pending": wait}[workflow_type],
        history_for,
        kv,
        NoOpSerializer(),
    )
    await mgr.__aenter__()
    shutdown = None
    try:
        await mgr.start_workflow("bad", "bad")
        await mgr.start_workflow("pending", "pending")
        await asyncio.wait_for(asyncio.gather(*(event.wait() for event in reached.values())), 3)
        await asyncio.wait_for(cleanup_failed.wait(), 3)

        shutdown = asyncio.create_task(mgr.__aexit__(None, None, None))
        await asyncio.wait_for(pending_cleanup_entered.wait(), 3)
        assert not shutdown.done(), "shutdown returned before pending workflow cleanup"
        assert await kv.has_key("pending")
        assert await kv.has_key("bad")  # failed cleanup preserves registration and reserves the ID
    finally:
        # Always open the finally-block gate before awaiting manager shutdown.
        release_pending_cleanup.set()
        if shutdown is None:
            shutdown = asyncio.create_task(mgr.__aexit__(None, None, None))
        with pytest.raises(ExceptionGroup) as caught:
            await asyncio.wait_for(shutdown, 3)
        assert caught.value.subgroup(OSError) is not None
    assert pending_cleanup_finished.is_set()

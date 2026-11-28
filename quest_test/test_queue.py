import asyncio

import pytest

from quest import ListHistory, Queue, Workflow, task
from testing_utils import Gate, snapshot_matching, wait_for, wait_for_gate


@pytest.mark.asyncio
async def test_queue_preserves_fifo_for_equal_and_nested_values():
    # Scenario QU01: one queue returns submissions in FIFO order, retaining a
    # repeated equal item and a representative nested payload.
    values = ["same", {"items": [1, {"ok": True}]}, "same", None]
    received = []

    async def workflow():
        async with Queue(None, "fifo") as queue:
            for value in values:
                await queue.put(value)
            for _ in values:
                received.append(await queue.get())

    # Put all values before reading, then let the real workflow consume the queue.
    async with Workflow("queue-fifo", workflow) as running:
        await asyncio.wait_for(running, timeout=3)

    # Equal submissions remain separate FIFO entries and nested data is intact.
    assert received == values


@pytest.mark.asyncio
async def test_external_put_is_exposed_and_empty_get_waits_until_submission():
    # Scenarios QU02 and QU03: an empty public queue blocks its workflow reader;
    # the host can submit through name.put, while name.get remains hidden.
    get_started = asyncio.Event()
    receipt = asyncio.Event()
    keep_open = asyncio.Event()
    received = []

    async def workflow():
        async with Queue(None, "inbox") as queue:
            get_started.set()
            received.append(await queue.get())
            receipt.set()
            await keep_open.wait()

    async with Workflow("queue-external", workflow) as running:
        async with running.resource_stream([None]) as stream:
            surface = await snapshot_matching(
                stream, lambda view: (None, "inbox.put") in view.actions
            )
            assert surface.actions == [(None, "inbox.put")]
            await wait_for(get_started)

            # The reader announces readiness immediately before get. Its receipt
            # barrier, rather than the workflow's later keepalive, proves delivery.
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(receipt.wait(), timeout=0.05)
            with pytest.raises(Exception) as rejection:
                await asyncio.wait_for(
                    running.invoke_action(None, "inbox.get"), timeout=3
                )
            assert not isinstance(rejection.value, asyncio.TimeoutError)

            payload = {"from": "host", "values": [3, {"ready": True}]}
            await asyncio.wait_for(
                running.invoke_action(None, "inbox.put", payload), timeout=3
            )
            await wait_for(receipt)
            assert received == [payload]
            keep_open.set()
            await asyncio.wait_for(running, timeout=3)


@pytest.mark.asyncio
async def test_queue_replay_does_not_redeliver_consumed_backlog_items():
    # Scenario QU04: reconstruct a queue after consuming only its head. Replay
    # rebuilds the pending backlog, skips the already-recorded consumption, and
    # leaves the remaining items available in their original order.
    history = ListHistory()
    checkpoint = Gate()
    observed = []
    first_item = "already-consumed"
    remaining = [{"nested": ["second", 2]}, "third"]

    async def workflow():
        async with Queue(None, "backlog") as queue:
            await queue.put(first_item)
            for item in remaining:
                await queue.put(item)
            observed.append(await queue.get())
            await checkpoint.wait()
            observed.extend([await queue.get(), await queue.get()])

    # Suspend after the first get is recorded, leaving two entries unconsumed.
    async with Workflow("queue-backlog", workflow, storage=history):
        await wait_for_gate(checkpoint)

    # Use fresh host coordination with the same workflow path and history.
    replay_checkpoint = Gate()
    checkpoint = replay_checkpoint
    async with Workflow("queue-backlog", workflow, storage=history) as resumed:
        await wait_for_gate(replay_checkpoint)
        replay_checkpoint.release.set()
        await asyncio.wait_for(resumed, timeout=3)

    # The consumed head appears once per execution; replay's remaining gets are
    # the pending FIFO suffix, not a redelivery of that head.
    assert observed == [first_item, first_item, *remaining]


@pytest.mark.asyncio
async def test_managed_queue_producers_and_consumer_replay_coordinated_delivery():
    # Scenario QU05: two managed producers submit distinct values to one managed
    # consumer. Both producer bodies are ready before either put is recorded;
    # replay repeats that explicit ordering and delivers each item once per run.
    history = ListHistory()
    delivered = []
    checkpoint = Gate()

    def fresh_controls():
        return (
            {item: asyncio.Event() for item in ("one", "two")},
            {item: asyncio.Event() for item in ("one", "two")},
            {item: asyncio.Event() for item in ("one", "two")},
        )

    ready, release, put_done = fresh_controls()

    @task
    async def producer(queue, item):
        ready[item].set()
        await release[item].wait()
        await queue.put(item)
        put_done[item].set()

    @task
    async def consumer(queue):
        return [await queue.get(), await queue.get()]

    async def workflow():
        async with Queue(None, "shared") as queue:
            consuming = consumer(queue)
            first = producer(queue, "one")
            second = producer(queue, "two")
            # Establish both task starts before ordering either queue operation.
            await wait_for(ready["one"])
            await wait_for(ready["two"])
            release["one"].set()
            await wait_for(put_done["one"])
            release["two"].set()
            delivered.extend(await consuming)
            await first
            await second
            await checkpoint.wait()

    # Record a deliberately coordinated submission order, then suspend after
    # both deliveries and producer results have completed.
    async with Workflow("queue-managed-users", workflow, storage=history):
        await wait_for_gate(checkpoint)

    # Fresh events prevent first-run readiness/release signals bypassing replay.
    ready, release, put_done = fresh_controls()
    checkpoint = Gate()
    async with Workflow("queue-managed-users", workflow, storage=history) as resumed:
        await wait_for_gate(checkpoint)
        checkpoint.release.set()
        await asyncio.wait_for(resumed, timeout=3)

    # The explicitly coordinated FIFO order is stable on replay, with no lost
    # or duplicated distinct submission within either execution.
    assert delivered == ["one", "two", "one", "two"]


@pytest.mark.asyncio
async def test_queue_scope_withdrawal_and_later_fresh_queue_independence():
    # Scenario QU06: the put route is withdrawn when its queue scope ends, and
    # a later newly constructed queue can accept its own submission. This makes
    # no claim about retaining backlog after a resource is destroyed.
    first_ready = asyncio.Event()
    end_first = asyncio.Event()
    first_exited = asyncio.Event()
    first_received = asyncio.Event()
    start_second = asyncio.Event()
    second_received = asyncio.Event()
    finish = asyncio.Event()
    received = []

    async def workflow():
        async with Queue(None, "phase") as first:
            first_ready.set()
            received.append(await first.get())
            first_received.set()
            await end_first.wait()
        first_exited.set()
        await start_second.wait()
        async with Queue(None, "phase") as second:
            received.append(await second.get())
            second_received.set()
            await finish.wait()

    async with Workflow("queue-scope", workflow) as running:
        async with running.resource_stream([None]) as stream:
            await snapshot_matching(
                stream, lambda view: (None, "phase.put") in view.actions
            )
            await wait_for(first_ready)
            await asyncio.wait_for(
                running.invoke_action(None, "phase.put", "first-scope"), timeout=3
            )
            await wait_for(first_received)
            assert received == ["first-scope"]
            end_first.set()
            await wait_for(first_exited)
            withdrawn = await snapshot_matching(stream, lambda view: not view.actions)
            assert withdrawn.actions == []
            with pytest.raises(Exception) as rejection:
                await asyncio.wait_for(
                    running.invoke_action(None, "phase.put", "after-withdrawal"),
                    timeout=3,
                )
            assert not isinstance(rejection.value, asyncio.TimeoutError)

            start_second.set()
            second_surface = await snapshot_matching(
                stream, lambda view: (None, "phase.put") in view.actions
            )
            assert second_surface.actions == [(None, "phase.put")]
            await asyncio.wait_for(
                running.invoke_action(None, "phase.put", "fresh-scope"), timeout=3
            )
            await wait_for(second_received)
            assert received == ["first-scope", "fresh-scope"]
            finish.set()
            await asyncio.wait_for(running, timeout=3)

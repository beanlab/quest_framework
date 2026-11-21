import asyncio

import pytest

from quest import (
    IdentityQueue,
    LocalFileSystemBlobStorage,
    PersistentHistory,
    Action,
    State,
    Workflow,
)
from testing_utils import snapshot_matching, wait_for


@pytest.mark.asyncio
async def test_identity_queue_put_returns_the_identity_consumed_with_its_item():
    # Scenarios IQ01 and IQ02: each put returns the identity carried with its
    # item, and equal submissions remain distinct without imposing an ID format.
    submissions = [{"label": "same", "value": 1}, {"label": "same", "value": 1}]
    returned_ids = []
    consumed_pairs = []

    async def workflow():
        async with IdentityQueue(None, "enrollment") as queue:
            for item in submissions:
                returned_ids.append(await queue.put(item))
            for _ in submissions:
                consumed_pairs.append(await queue.get())

    # Put both equal payloads before consuming; the ordinary workflow records
    # the generated IDs and the exact pairs returned by the queue.
    async with Workflow("identity-queue-correlation", workflow) as running:
        await asyncio.wait_for(running, timeout=3)

    assert len(returned_ids) == 2
    assert returned_ids[0] != returned_ids[1]
    assert consumed_pairs == list(zip(returned_ids, submissions))


@pytest.mark.asyncio
async def test_returned_identity_scopes_followup_state_and_action():
    # Scenario IQ03: the identity returned to one submitter scopes that
    # participant's follow-up state and action; presenting another identity
    # neither reveals nor invokes those resources. Identity names are not auth.
    enrolled = asyncio.Event()
    finish = asyncio.Event()
    participant_ids = []
    followup_reads = []

    async def workflow():
        async with IdentityQueue(None, "join") as queue:
            # Consume two host submissions, then use each returned identity as
            # the explicit owner of that participant's subsequent interface.
            participants = [await queue.get(), await queue.get()]
            participant_ids.extend(identity for identity, _ in participants)
            async with State(participant_ids[0], "welcome", participants[0][1]):
                async with State(participant_ids[1], "welcome", participants[1][1]):
                    async def confirm(identity):
                        followup_reads.append(identity)
                        return identity

                    async with Action(participant_ids[0], "confirm", confirm):
                        enrolled.set()
                        await finish.wait()

    async with Workflow("identity-queue-scope", workflow) as running:
        # The public enrollment route exists before either participant submits.
        async with running.resource_stream([None]) as public_stream:
            await snapshot_matching(
                public_stream, lambda view: (None, "join.put") in view.actions
            )
        first_id = await asyncio.wait_for(
            running.invoke_action(None, "join.put", "alice"), timeout=3
        )
        second_id = await asyncio.wait_for(
            running.invoke_action(None, "join.put", "bob"), timeout=3
        )
        await wait_for(enrolled)

        # State and action visibility follow only explicitly selected identities.
        async with running.resource_stream([first_id]) as first_stream:
            first_view = await snapshot_matching(
                first_stream,
                lambda view: (first_id, "welcome", "alice") in view.state,
            )
            assert first_view.state == [(first_id, "welcome", "alice")]
            assert first_view.actions == [(first_id, "confirm")]
        async with running.resource_stream([second_id]) as second_stream:
            second_view = await snapshot_matching(
                second_stream,
                lambda view: (second_id, "welcome", "bob") in view.state,
            )
            assert second_view.state == [(second_id, "welcome", "bob")]
            assert second_view.actions == []

        with pytest.raises(Exception) as rejection:
            await asyncio.wait_for(
                running.invoke_action(second_id, "confirm", second_id), timeout=3
            )
        assert not isinstance(rejection.value, asyncio.TimeoutError)
        assert await asyncio.wait_for(
            running.invoke_action(first_id, "confirm", first_id), timeout=3
        ) == first_id
        finish.set()
        await asyncio.wait_for(running, timeout=3)

    assert participant_ids == [first_id, second_id]
    assert followup_reads == [first_id]


@pytest.mark.asyncio
async def test_externally_returned_identity_survives_persistent_replay(tmp_path):
    # Scenario IQ04: capture the external put result, suspend before the
    # workflow consumes it, and reopen disk-backed history with fresh workflow,
    # storage, and history objects. The recovered pair must retain that identity.
    root = tmp_path / "identity-history"
    ready = asyncio.Event()
    consume = asyncio.Event()
    consumed = []
    submitted = {"participant": "persistent-user"}

    def fresh_history():
        return PersistentHistory("identity-queue-replay", LocalFileSystemBlobStorage(root))

    async def workflow():
        async with IdentityQueue(None, "persistent") as queue:
            ready.set()
            await consume.wait()
            consumed.append(await queue.get())

    # Expose put, submit once, and wait until its returned identity is known.
    # The workflow is still held before get, so the identity is externally
    # captured before consumption begins.
    async with Workflow("identity-queue-persistent", workflow, storage=fresh_history()) as first:
        async with first.resource_stream([None]) as stream:
            await snapshot_matching(
                stream, lambda view: (None, "persistent.put") in view.actions
            )
            await wait_for(ready)
            identity = await asyncio.wait_for(
                first.invoke_action(None, "persistent.put", submitted), timeout=3
            )

    # Fresh controls and public persistence objects reconstruct the identical
    # workflow path; release its pre-consumption checkpoint and await the pair.
    ready = asyncio.Event()
    consume = asyncio.Event()
    async with Workflow("identity-queue-persistent", workflow, storage=fresh_history()) as resumed:
        await wait_for(ready)
        consume.set()
        await asyncio.wait_for(resumed, timeout=3)

    assert consumed == [(identity, submitted)]


@pytest.mark.asyncio
async def test_identity_queue_exposes_put_hides_get_and_preserves_submission_pairs():
    # Scenario IQ05: the host sees only put, and two sequential external
    # submissions are delivered in FIFO order with each generated identity
    # still associated with its own payload.
    ready = asyncio.Event()
    received = asyncio.Event()
    finish = asyncio.Event()
    delivered = []
    payloads = [{"sender": "one", "n": 1}, {"sender": "two", "n": 2}]

    async def workflow():
        async with IdentityQueue(None, "inbox") as queue:
            ready.set()
            delivered.extend([await queue.get(), await queue.get()])
            received.set()
            await finish.wait()

    async with Workflow("identity-queue-surface", workflow) as running:
        async with running.resource_stream([None]) as stream:
            surface = await snapshot_matching(
                stream, lambda view: (None, "inbox.put") in view.actions
            )
            assert surface.actions == [(None, "inbox.put")]
            await wait_for(ready)

            with pytest.raises(Exception) as rejection:
                await asyncio.wait_for(running.invoke_action(None, "inbox.get"), timeout=3)
            assert not isinstance(rejection.value, asyncio.TimeoutError)

            first_id = await asyncio.wait_for(
                running.invoke_action(None, "inbox.put", payloads[0]), timeout=3
            )
            second_id = await asyncio.wait_for(
                running.invoke_action(None, "inbox.put", payloads[1]), timeout=3
            )
            # Neither external put's return alone asserts workflow delivery;
            # this receive barrier proves both get calls completed before checking.
            await wait_for(received)
            assert delivered == [(first_id, payloads[0]), (second_id, payloads[1])]
            finish.set()
            await asyncio.wait_for(running, timeout=3)

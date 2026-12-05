"""Compact consumer workflows combining Quest's public execution surfaces."""

import asyncio

import pytest

from quest import (
    Action,
    IdentityQueue,
    InMemoryBlobStorage,
    PersistentHistory,
    Queue,
    Resource,
    State,
    Workflow,
    action,
    alias,
    step,
)
from testing_utils import in_memory_manager, snapshot_matching, wait_for


TIMEOUT = 4


def manager_factory(storage, namespace, workflows):
    return in_memory_manager(storage, namespace, workflows)


@pytest.mark.asyncio
async def test_conversation_rebuilds_local_history_without_replaying_consumed_input():
    # CX01: the workflow reconstructs its ordinary conversation list on every
    # attempt, while Queue consumption and completed model-like step outcomes
    # replay from shared persistent history. The host stops after turn one.
    storage = InMemoryBlobStorage()
    first_turn = asyncio.Event()
    at_turn_boundary = asyncio.Event()
    release_turn = asyncio.Event()
    second_turn = asyncio.Event()
    effects = []
    conversations = []

    @step
    async def model_reply(history):
        effects.append(list(history))
        return f"reply-{len(history)}"

    async def conversation():
        history = []
        async with Queue(None, "message") as inbox:
            history.append(await inbox.get())
            history.append(await model_reply(history.copy()))
            conversations.append(list(history))
            first_turn.set()
            at_turn_boundary.set()
            await release_turn.wait()

            # The second get is reached only after replay reconstructed turn one;
            # no host resubmission is needed for the already-consumed first input.
            history.append(await inbox.get())
            history.append(await model_reply(history.copy()))
            conversations.append(list(history))
            second_turn.set()
        return history

    async with manager_factory(storage, "cx01", {"chat": conversation}) as manager:
        await manager.start_workflow("chat", "dialogue", delete_on_finish=False)
        async with manager.resource_stream("dialogue", [None]) as stream:
            await snapshot_matching(stream, lambda view: (None, "message.put") in view.actions, TIMEOUT)
        await asyncio.wait_for(manager.invoke_action("dialogue", None, "message.put", "hello"), TIMEOUT)
        await wait_for(first_turn, TIMEOUT)
        assert effects == [["hello"]]
        # Leaving the manager gracefully suspends at an ordinary local checkpoint.

    at_turn_boundary = asyncio.Event()
    release_turn = asyncio.Event()
    second_turn = asyncio.Event()
    async with manager_factory(storage, "cx01", {"chat": conversation}) as resumed:
        await wait_for(at_turn_boundary, TIMEOUT)
        assert effects == [["hello"]]  # completed model effect was not repeated
        release_turn.set()
        async with resumed.resource_stream("dialogue", [None]) as stream:
            await snapshot_matching(stream, lambda view: (None, "message.put") in view.actions, TIMEOUT)
        await asyncio.wait_for(resumed.invoke_action("dialogue", None, "message.put", "again"), TIMEOUT)
        await wait_for(second_turn, TIMEOUT)
        assert await asyncio.wait_for(resumed.get_workflow_result("dialogue"), TIMEOUT) == [
            "hello", "reply-1", "again", "reply-3"
        ]

    assert effects == [["hello"], ["hello", "reply-1", "again"]]
    assert conversations == [
        ["hello", "reply-1"],
        ["hello", "reply-1"],
        ["hello", "reply-1", "again", "reply-3"],
    ]


@pytest.mark.asyncio
async def test_public_enrollment_identity_rebuilds_private_phase_after_restart():
    # CX02: a public IdentityQueue returns the participant identity to the host.
    # Replay crosses enrollment into a private interface, where only that exact
    # returned identity can observe and invoke the participant's action.
    storage = InMemoryBlobStorage()
    private_phase = asyncio.Event()
    finish = asyncio.Event()
    participant_ids = []
    calls = []

    async def game():
        async with IdentityQueue(None, "join") as enrollment:
            identity, name = await enrollment.get()
        participant_ids.append(identity)

        async def confirm():
            calls.append(identity)
            return name

        async with State(identity, "welcome", name):
            async with Action(identity, "confirm", confirm):
                private_phase.set()
                await finish.wait()

    async with manager_factory(storage, "cx02", {"game": game}) as manager:
        await manager.start_workflow("game", "session", delete_on_finish=False)
        async with manager.resource_stream("session", [None]) as stream:
            await snapshot_matching(stream, lambda view: (None, "join.put") in view.actions, TIMEOUT)
        identity = await asyncio.wait_for(manager.invoke_action("session", None, "join.put", "Ada"), TIMEOUT)
        await wait_for(private_phase, TIMEOUT)

    private_phase = asyncio.Event()
    finish = asyncio.Event()
    async with manager_factory(storage, "cx02", {"game": game}) as resumed:
        await wait_for(private_phase, TIMEOUT)
        async with resumed.resource_stream("session", [identity]) as stream:
            view = await snapshot_matching(
                stream,
                lambda current: (identity, "welcome", "Ada") in current.state
                and (identity, "confirm") in current.actions,
                TIMEOUT,
            )
            assert view.state == [(identity, "welcome", "Ada")]
        async with resumed.resource_stream("session", [None]) as public_stream:
            public_view = await snapshot_matching(public_stream, lambda current: True, TIMEOUT)
            assert (identity, "confirm") not in public_view.actions
        with pytest.raises(Exception) as rejection:
            await asyncio.wait_for(resumed.invoke_action("session", "wrong-user", "confirm"), TIMEOUT)
        assert not isinstance(rejection.value, asyncio.TimeoutError)
        assert await asyncio.wait_for(resumed.invoke_action("session", identity, "confirm"), TIMEOUT) == "Ada"
        finish.set()
        await asyncio.wait_for(resumed.get_workflow_result("session"), TIMEOUT)

    assert participant_ids == [identity, identity]
    assert calls == [identity]


@pytest.mark.asyncio
async def test_external_id_alias_routes_filtered_queue_across_restart_and_withdraws():
    # CX03: a recorded lookup obtains the host-facing route, alias scopes that
    # route, and a private Queue still requires its separately selected identity.
    storage = InMemoryBlobStorage()
    queued = asyncio.Event()
    ready = asyncio.Event()
    received = []
    lookups = []

    @step
    async def resolve_external_id():
        lookups.append("lookup")
        return "ticket-42"

    async def workflow():
        external_id = await resolve_external_id()
        async with alias(external_id):
            async with Queue("operator", "reply") as inbox:
                ready.set()
                received.append(await inbox.get())
                queued.set()

    async with manager_factory(storage, "cx03", {"route": workflow}) as manager:
        await manager.start_workflow("route", "canonical", delete_on_finish=False)
        await wait_for(ready, TIMEOUT)

    ready = asyncio.Event()
    queued = asyncio.Event()
    async with manager_factory(storage, "cx03", {"route": workflow}) as resumed:
        await wait_for(ready, TIMEOUT)
        assert lookups == ["lookup"]
        async with resumed.resource_stream("ticket-42", ["other"]) as wrong_stream:
            wrong = await snapshot_matching(wrong_stream, lambda view: True, TIMEOUT)
            assert wrong.actions == []
        async with resumed.resource_stream("ticket-42", ["operator"]) as stream:
            current = await snapshot_matching(
                stream, lambda view: ("operator", "reply.put") in view.actions, TIMEOUT
            )
            assert current.actions == [("operator", "reply.put")]
        await asyncio.wait_for(resumed.invoke_action("ticket-42", "operator", "reply.put", "accepted"), TIMEOUT)
        await wait_for(queued, TIMEOUT)
        assert await asyncio.wait_for(resumed.get_workflow_result("canonical"), TIMEOUT) is None
        with pytest.raises(KeyError):
            resumed.resource_stream("ticket-42", ["operator"])

    assert received == ["accepted"]
    assert lookups == ["lookup"]


@pytest.mark.asyncio
async def test_accepted_resource_action_replays_nested_effect_and_publishes_confirmation():
    # CX04: a public Workflow accepts a request through a Resource action with
    # nested steps. Stop after the first nested effect completes but before the
    # action finishes; replay recovers the accepted request, skips that completed
    # effect, then the confirmation state lets a caller with a lost response verify success.
    storage = InMemoryBlobStorage()
    first_effects = []
    first_checkpoint = asyncio.Event()
    continue_action = asyncio.Event()
    action_finished = asyncio.Event()

    def fresh_history():
        return PersistentHistory("cx04", storage)

    @step
    async def prepare_request(request_id):
        first_effects.append(request_id)
        return f"prepared:{request_id}"

    @step
    async def commit_request(request_id):
        return f"committed:{request_id}"

    async def process(request_id):
        await prepare_request(request_id)
        first_checkpoint.set()
        await continue_action.wait()
        result = await commit_request(request_id)
        await confirmation.set(result)
        action_finished.set()
        return result

    confirmation = None

    class RequestResource(Resource):
        def __init__(self):
            super().__init__(None, "request")
            self.confirmed = State(None, "confirmation", None)

        @action
        async def accept(self, request_id):
            return await process(request_id)

    async def service():
        nonlocal confirmation
        resource = RequestResource()
        async with resource as active:
            confirmation = active.confirmed
            # This service intentionally stays alive after the action completes.
            await asyncio.Event().wait()

    async with Workflow("cx04", service, storage=fresh_history()) as first:
        async with first.resource_stream([None]) as stream:
            initial = await snapshot_matching(
                stream,
                lambda view: (None, "request.accept") in view.actions
                and (None, "confirmation") in [(identity, name) for identity, name, _ in view.state],
                TIMEOUT,
            )
            assert initial.state == [(None, "confirmation", None)]
            # This task represents the accepted invocation; the workflow context
            # is deliberately suspended before its result can be returned.
            request = first.invoke_action(None, "request.accept", "order-7")
            await wait_for(first_checkpoint, TIMEOUT)
            assert first_effects == ["order-7"]
            # Do not wait on request: it cannot resolve while the action is gated.
        # Leaving the context suspends the accepted invocation in retained history.

    first_checkpoint = asyncio.Event()
    continue_action = asyncio.Event()
    action_finished = asyncio.Event()
    confirmation = None
    async with Workflow("cx04", service, storage=fresh_history()) as resumed:
        # Replay reaches the same post-effect gate using the accepted history.
        await wait_for(first_checkpoint, TIMEOUT)
        assert first_effects == ["order-7"]
        continue_action.set()
        await wait_for(action_finished, TIMEOUT)
        async with resumed.resource_stream([None]) as stream:
            published = await snapshot_matching(
                stream,
                lambda view: (None, "confirmation", "committed:order-7") in view.state,
                TIMEOUT,
            )
            assert published.state == [(None, "confirmation", "committed:order-7")]
        # The service intentionally waits forever; do not await the root task.

    assert first_effects == ["order-7"]

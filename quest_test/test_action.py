import asyncio

import pytest

from quest import Action, LocalFileSystemBlobStorage, PersistentHistory, State, Workflow, step


async def wait_for(event):
    await asyncio.wait_for(event.wait(), timeout=3)


async def next_snapshot(stream):
    return await asyncio.wait_for(anext(stream), timeout=3)


async def snapshot_matching(stream, predicate):
    # Streams are current views, so skip empty/earlier snapshots until the
    # expected resource has actually been published.
    for _ in range(20):
        snapshot = await next_snapshot(stream)
        if predicate(snapshot):
            return snapshot
    raise AssertionError("Expected resource snapshot was not published")


@pytest.mark.asyncio
async def test_action_callable_arguments_and_temporal_cleanup():
    # Scenarios AC01, AC02, and AC10: a standalone action routes positional and
    # keyword arguments only while its scope is active; normal and caught-error
    # exits withdraw it, and the same identity/name can be reused later.
    entered = asyncio.Event()
    allow_exception = asyncio.Event()
    exception_exited = asyncio.Event()
    allow_reuse = asyncio.Event()
    reused = asyncio.Event()
    finish = asyncio.Event()
    calls = []

    async def combine(prefix, amount, *, suffix="!"):
        calls.append((prefix, amount, suffix))
        return f"{prefix}:{amount}{suffix}"

    # Keeping phase controls explicit makes normal/error withdrawal observable
    # before the same identity/name is registered again.
    async def phased_workflow():
        async with Action("actor", "convert", combine):
            entered.set()
            await allow_exception.wait()
        try:
            async with Action("actor", "convert", combine):
                raise ValueError("leave action scope")
        except ValueError:
            pass
        exception_exited.set()
        await allow_reuse.wait()
        async with Action("actor", "convert", combine):
            reused.set()
            await finish.wait()

    async with Workflow("action-temporal", phased_workflow) as running:
        # Workflow.invoke_action is the public host-facing wrapper for the
        # external action route; before entry and for another identity it rejects.
        with pytest.raises(Exception):
            await running.invoke_action("actor", "convert", "early", 0)
        await wait_for(entered)
        assert await running.invoke_action("actor", "convert", "item", 4, suffix="?") == "item:4?"
        with pytest.raises(Exception):
            await running.invoke_action("other", "convert", "hidden", 0)
        allow_exception.set()
        await wait_for(exception_exited)
        with pytest.raises(Exception):
            await running.invoke_action("actor", "convert", "after-error", 0)
        allow_reuse.set()
        await wait_for(reused)
        assert await running.invoke_action("actor", "convert", "again", 5) == "again:5!"
        finish.set()
        await asyncio.wait_for(running, timeout=3)
        with pytest.raises(Exception):
            await running.invoke_action("actor", "convert", "after-exit", 0)

    # Only the two active-scope requests reached the callable; withdrawal and
    # same-name reuse did not add calls of their own.
    assert calls == [("item", 4, "?"), ("again", 5, "!")]


@pytest.mark.asyncio
async def test_action_identity_scope_none_is_explicit_and_roles_are_shared():
    # Scenario AC03 and ID01-ID03: streams select only the identities explicitly
    # supplied, including None; actors sharing a role can invoke that role's action.
    ready = asyncio.Event()
    finish = asyncio.Event()
    invocations = []

    async def workflow():
        async with Action(None, "public", lambda: _record(invocations, "public")):
            async with Action("reviewer", "approve", lambda who: _record(invocations, who)):
                ready.set()
                await finish.wait()

    async with Workflow("action-scope", workflow) as running:
        # Each stream presents exactly its selected identity; in particular,
        # None is explicit here rather than implicitly added to actor views.
        async with running.resource_stream([None]) as public_stream:
            public = await snapshot_matching(
                public_stream, lambda snapshot: (None, "public") in snapshot.actions
            )
            assert public.actions == [(None, "public")]
        async with running.resource_stream(["alice"]) as alice_stream:
            alice = await next_snapshot(alice_stream)
            assert alice.actions == []
        async with running.resource_stream(["reviewer"]) as role_stream:
            role = await next_snapshot(role_stream)
            assert role.actions == [("reviewer", "approve")]
        # Alice cannot route to the role action by her own identity; callers
        # presenting the shared reviewer role can both invoke it.
        with pytest.raises(Exception):
            await running.invoke_action("alice", "approve", "alice")
        assert await running.invoke_action("reviewer", "approve", "alice") == "alice"
        assert await running.invoke_action("reviewer", "approve", "bob") == "bob"
        assert await running.invoke_action(None, "public") == "public"
        finish.set()
        await asyncio.wait_for(running, timeout=3)
    # The log records the two role-routed calls and explicit public call only.
    assert invocations == ["alice", "bob", "public"]


async def _record(log, value):
    log.append(value)
    return value


@pytest.mark.asyncio
async def test_internal_only_action_is_not_advertised_or_externally_callable():
    # Scenario AC04: external=False hides this action from external callers; it
    # does not forbid ordinary workflow code from calling its own function.
    ready = asyncio.Event()
    finish = asyncio.Event()
    results = []

    async def workflow():
        async def secret(value):
            return value.upper()

        async with Action("staff", "secret", secret, external=False):
            results.append(await secret("inside"))
            ready.set()
            await finish.wait()

    async with Workflow("action-hidden", workflow) as running:
        # The observer sees no externally exposed route despite the live scope.
        async with running.resource_stream(["staff"]) as stream:
            snapshot = await next_snapshot(stream)
            assert snapshot.actions == []
        await wait_for(ready)
        rejection = None
        try:
            await running.invoke_action("staff", "secret", "outside")
        except Exception as error:
            rejection = error
        # This public wrapper delegates to the external path, which must reject
        # the hidden action. Leave the scope cleanly before asserting rejection.
        finish.set()
        await asyncio.wait_for(running, timeout=3)
        assert rejection is not None, "external=False action was externally callable"
    # Internal ordinary workflow code called the function, while the host's
    # public external route was rejected and never reached it.
    assert results == ["INSIDE"]


@pytest.mark.asyncio
async def test_action_failure_is_invocation_only_and_workflow_remains_usable():
    # Scenario AC05: an action's exception rejects that request only; the
    # workflow stays active and a subsequent invocation succeeds.
    ready = asyncio.Event()
    finish = asyncio.Event()

    async def workflow():
        async def maybe_fail(value):
            if value == "bad":
                raise ValueError("rejected")
            return value.upper()

        async with Action("client", "submit", maybe_fail):
            ready.set()
            await finish.wait()

    async with Workflow("action-failure", workflow) as running:
        # Wait until registration is active before comparing a rejected request
        # with a later successful one on the same still-running workflow.
        await wait_for(ready)
        with pytest.raises(ValueError, match="rejected"):
            await running.invoke_action("client", "submit", "bad")
        assert await running.invoke_action("client", "submit", "good") == "GOOD"
        finish.set()
        await asyncio.wait_for(running, timeout=3)


@pytest.mark.asyncio
async def test_persisted_accepted_action_request_recovers_and_confirms(tmp_path):
    # Scenario AC06: after invoke_action returns its task, the request is durably
    # accepted. Interrupt while its body is unfinished; fresh public workflow,
    # history, and storage objects replay it and publish confirmation. The caller
    # uses confirmation rather than an individual lost-response lookup.
    root = tmp_path / "action-history"
    executions = []
    attempts = asyncio.Queue()

    def fresh_history():
        return PersistentHistory("pending-action", LocalFileSystemBlobStorage(root))

    async def workflow():
        gate = asyncio.Event()
        body_started = asyncio.Event()
        completed = asyncio.Event()
        keep_confirmation_open = asyncio.Event()
        # Give the host this execution's controls, so recovery never waits on
        # the already-set body event from the interrupted first run.
        attempts.put_nowait((gate, body_started, keep_confirmation_open))
        async with State("submitter", "confirmation", None) as confirmation:
            async def accept(token):
                executions.append(token)
                body_started.set()
                await gate.wait()
                await confirmation.set({"accepted": token})
                completed.set()
                return "done"

            async with Action("submitter", "accept", accept):
                await completed.wait()
                # Retain confirmation long enough for the host to observe it.
                await keep_confirmation_open.wait()

    # First execution records the external request and stops inside its body.
    async with Workflow("action-persistent", workflow, storage=fresh_history()) as first:
        # Observe registration before submitting through Workflow.invoke_action,
        # the host's external route (delegating to Historian.external_invoke_action,
        # not workflow-internal Historian.invoke_action). Its task represents an
        # accepted request, not its final result.
        async with first.resource_stream(["submitter"]) as stream:
            await snapshot_matching(
                stream, lambda snapshot: ("submitter", "accept") in snapshot.actions
            )
            request = first.invoke_action("submitter", "accept", "ticket-7")
            _, first_body_started, _ = await asyncio.wait_for(attempts.get(), timeout=3)
            await wait_for(first_body_started)
            # The accepted action body is now suspended at its host gate; exit
            # before its result/confirmation can be observed.
        # A fresh run must reconstruct this accepted, unfinished request.

    # New workflow/history/storage objects rebuild resources and replay the request.
    async with Workflow("action-persistent", workflow, storage=fresh_history()) as resumed:
        # Wait for this execution's new controls and body entry before opening a
        # stream whose initial view also waits for replay completion.
        gate, recovered_body_started, keep_open = await asyncio.wait_for(attempts.get(), timeout=3)
        await wait_for(recovered_body_started)
        recovered_body_entered = True
        # Releasing the replayed request lets the workflow publish confirmation;
        # no intermediate replay snapshot is part of this recovery contract.
        gate.set()
        async with resumed.resource_stream(["submitter"]) as stream:
            confirmed = await snapshot_matching(
                stream,
                lambda view: ("submitter", "confirmation", {"accepted": "ticket-7"})
                in view.state,
            )
            confirmation_published = True
            keep_open.set()
            assert confirmed.state == [
                ("submitter", "confirmation", {"accepted": "ticket-7"})
            ]
        await asyncio.wait_for(resumed, timeout=3)
    # Replay entered the unfinished body again, completed the request, and
    # published the caller-facing confirmation; the lost first response itself
    # is not looked up, and the body attempt is visible twice.
    assert recovered_body_entered, "Accepted unfinished request did not recover on replay"
    assert confirmation_published
    assert executions == ["ticket-7", "ticket-7"]


@pytest.mark.asyncio
async def test_withdrawn_action_race_fails_second_request_without_failing_workflow():
    # Scenario AC07: two clients observe the same action; the first invocation
    # triggers scope withdrawal, so the later request fails without reviving it.
    entered = asyncio.Event()
    finish = asyncio.Event()
    keep_alive = asyncio.Event()
    calls = []

    async def workflow():
        async def close(value):
            calls.append(value)
            finish.set()
            return value

        async with Action("client", "close", close):
            entered.set()
            await finish.wait()
        # Keep the workflow active so the observer can receive the withdrawal
        # snapshot before normal stream completion closes it.
        await keep_alive.wait()

    async with Workflow("action-withdrawal-race", workflow) as running:
        # Keep an observer attached so the host can see the action disappear
        # after the first invocation causes its workflow scope to close.
        async with running.resource_stream(["client"]) as stream:
            await snapshot_matching(
                stream, lambda snapshot: ("client", "close") in snapshot.actions
            )
            await wait_for(entered)
            assert await running.invoke_action("client", "close", "first") == "first"
            withdrawn = await next_snapshot(stream)
            assert withdrawn.actions == []
            with pytest.raises(Exception):
                await running.invoke_action("client", "close", "second")
        keep_alive.set()
        await asyncio.wait_for(running, timeout=3)
    # The withdrawn route rejected the second request without re-entering its
    # body or failing the still-live workflow.
    assert calls == ["first"]


@pytest.mark.asyncio
async def test_yielding_action_bodies_coordinate_concurrently():
    # Scenario AC08: action bodies can yield; the host waits until both are
    # executing before releasing either, asserting coordinated outcomes without
    # assuming actions are atomic across awaits.
    started = {"one": asyncio.Event(), "two": asyncio.Event()}
    release = {"one": asyncio.Event(), "two": asyncio.Event()}
    finish = asyncio.Event()

    async def workflow():
        async def work(label):
            started[label].set()
            await release[label].wait()
            return label.upper()

        async with Action("worker", "work", work):
            await finish.wait()

    async with Workflow("action-yielding", workflow) as running:
        # Confirm the route is published before dispatching both host requests.
        async with running.resource_stream(["worker"]) as stream:
            await snapshot_matching(
                stream, lambda snapshot: ("worker", "work") in snapshot.actions
            )
        first = running.invoke_action("worker", "work", "one")
        second = running.invoke_action("worker", "work", "two")
        # Both bodies have entered and yielded at their own gate before either
        # is released, so this demonstrates overlap without assuming atomicity.
        await wait_for(started["one"])
        await wait_for(started["two"])
        release["two"].set()
        release["one"].set()
        assert await asyncio.wait_for(second, timeout=3) == "TWO"
        assert await asyncio.wait_for(first, timeout=3) == "ONE"
        # Each host task receives its own result regardless of release order.
        finish.set()
        await asyncio.wait_for(running, timeout=3)


@pytest.mark.asyncio
async def test_external_action_invocation_waits_for_replay_to_finish():
    # Scenario AC09: replay has rebuilt the action registration but is paused
    # before completion. A known route cannot run until reconstruction is released.
    history = []
    registered = asyncio.Event()
    before_recorded_state = asyncio.Event()
    after_recorded_state = asyncio.Event()
    state_written = asyncio.Event()
    keep_scope_open = asyncio.Event()
    body_calls = []
    body_started = asyncio.Event()

    async def workflow():
        async def ping():
            body_calls.append("called")
            body_started.set()
            return "pong"

        async with State("client", "progress", 0) as progress:
            async with Action("client", "ping", ping):
                registered.set()
                # The state write has a later historical record. On replay the
                # host holds here after registration, before that record is replayed.
                await before_recorded_state.wait()
                await progress.set(1)
                state_written.set()
                await after_recorded_state.wait()
                await keep_scope_open.wait()

    # Record a state change after action registration, then suspend at a later
    # host checkpoint so replay has an unreplayed event after the registration.
    before_recorded_state.set()
    async with Workflow("action-replay-gate", workflow, storage=history):
        await wait_for(registered)
        await wait_for(state_written)
    registered = asyncio.Event()
    before_recorded_state = asyncio.Event()
    after_recorded_state = asyncio.Event()
    state_written = asyncio.Event()
    keep_scope_open = asyncio.Event()

    # During reconstruction registration is restored, but the later recorded
    # state operation is held; the external request must wait behind that barrier.
    async with Workflow("action-replay-gate", workflow, storage=history) as resumed:
        await wait_for(registered)
        invocation = resumed.invoke_action("client", "ping")
        done, _ = await asyncio.wait({invocation}, timeout=0.1)
        barrier_held = not done and not body_started.is_set()
        before_recorded_state.set()
        after_recorded_state.set()
        outcome = await asyncio.wait_for(invocation, timeout=3)
        keep_scope_open.set()
        await asyncio.wait_for(resumed, timeout=3)
        assert barrier_held, "Invocation ran before reconstruction reached its barrier"
        assert outcome == "pong"
    # Initial execution did not receive a request; only the post-replay request
    # reaches the action body.
    assert body_calls == ["called"]

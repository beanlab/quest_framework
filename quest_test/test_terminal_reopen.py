"""Public Workflow outcomes retained after root completion or failure."""

import asyncio
import os
from uuid import uuid4

import pytest
import pytest_asyncio

from quest import Action, FileSystemHistory, ListHistory, Queue, Workflow, step, task


@pytest_asyncio.fixture(params=["list", "filesystem", "sqlite", "postgres"])
async def terminal_histories(request, tmp_path):
    """Create fresh public history objects over one retained backend."""
    backend = request.param
    namespace = "terminal-" + uuid4().hex
    engine = None
    if backend == "list":
        shared = ListHistory()

        def construct():
            return shared
    elif backend == "filesystem":
        def construct():
            return FileSystemHistory(namespace, tmp_path)
    else:
        pytest.importorskip("sqlalchemy")
        if backend == "postgres":
            url = os.environ.get("QUEST_TEST_POSTGRES_URL")
            if not url:
                pytest.skip("QUEST_TEST_POSTGRES_URL not configured")
            pytest.importorskip("asyncpg")
        else:
            pytest.importorskip("aiosqlite")
            url = f"sqlite+aiosqlite:///{tmp_path / 'terminal.db'}"
        from quest.extras.sql import SQLHistory, create_history_engine

        engine = create_history_engine(url)

        def construct():
            return SQLHistory(namespace, engine)

    def fresh():
        history = construct()
        return history

    yield fresh
    if engine is not None:
        await engine.dispose()


@pytest.mark.asyncio
async def test_completed_root_structured_result_reopens_without_repeating_effect(terminal_histories):
    # S14 successful-root scenario: an application retains a completed
    # registration workflow's history and later opens it to retrieve its result.
    effects = []

    @step
    async def issue_record():
        effects.append("issued")
        return {"account": "acct-17", "roles": ["reader", "owner"]}

    async def registration():
        record = await issue_record()
        return {"status": "complete", "record": record}

    expected = {"status": "complete", "record": {"account": "acct-17", "roles": ["reader", "owner"]}}
    async with Workflow("s14-structured", registration, storage=terminal_histories()) as first:
        assert await asyncio.wait_for(first, 3) == expected

    async with Workflow("s14-structured", registration, storage=terminal_histories()) as reopened:
        assert await asyncio.wait_for(reopened, 3) == expected
    assert effects == ["issued"]


@pytest.mark.asyncio
async def test_completed_none_root_reopens_as_success(terminal_histories):
    # S14 None outcome scenario: a completed workflow that has no return payload
    # remains a successful terminal outcome when its retained history is reopened.
    effects = []

    @step
    async def send_notice():
        effects.append("sent")
        return None

    async def notify():
        await send_notice()
        return None

    async with Workflow("s14-none", notify, storage=terminal_histories()) as first:
        assert await asyncio.wait_for(first, 3) is None
    async with Workflow("s14-none", notify, storage=terminal_histories()) as reopened:
        assert await asyncio.wait_for(reopened, 3) is None
    assert effects == ["sent"]


@pytest.mark.asyncio
async def test_failed_root_reopens_with_same_exception_type_and_arguments(terminal_histories):
    # S14 failed-root scenario: a completed audit effect precedes a reconstructable
    # root failure; reopening must expose that failure without repeating the effect.
    effects = []

    @step
    async def audit_failure():
        effects.append("audited")
        return "audit-9"

    async def workflow():
        audit_id = await audit_failure()
        raise LookupError("upstream unavailable", audit_id)

    expected_args = ("upstream unavailable", "audit-9")
    async with Workflow("s14-failure", workflow, storage=terminal_histories()) as first:
        with pytest.raises(LookupError) as caught:
            await asyncio.wait_for(first, 3)
        assert caught.value.args == expected_args

    async with Workflow("s14-failure", workflow, storage=terminal_histories()) as reopened:
        with pytest.raises(LookupError) as caught:
            await asyncio.wait_for(reopened, 3)
        assert caught.value.args == expected_args
    assert effects == ["audited"]


@pytest.mark.asyncio
async def test_nested_managed_tasks_and_steps_reopen_terminal_result():
    # S14 nested-work scenario: an awaited task tree rebuilds its ordinary code,
    # while completed steps preserve effects and the aggregate root result.
    history = ListHistory()
    effects = []

    @step
    async def leaf_effect(value):
        effects.append(value)
        return value * 3

    @task
    async def leaf(value):
        return await leaf_effect(value)

    @task
    async def branch(value):
        return {"left": await leaf(value), "right": await leaf(value + 1)}

    async def workflow():
        result = await branch(4)
        return {"branch": result, "total": result["left"] + result["right"]}

    expected = {"branch": {"left": 12, "right": 15}, "total": 27}
    async with Workflow("s14-nested", workflow, storage=history) as first:
        assert await asyncio.wait_for(first, 3) == expected
    async with Workflow("s14-nested", workflow, storage=history) as reopened:
        assert await asyncio.wait_for(reopened, 3) == expected
    assert effects == [4, 5]


@pytest.mark.asyncio
async def test_nested_task_failure_propagates_again_after_terminal_reopen():
    # S14 nested failure scenario: an awaited child task's step failure escapes
    # the root and remains observable on reopening, with no repeated effect.
    history = ListHistory()
    effects = []

    @step
    async def child_effect():
        effects.append("child effect")
        return "child-12"

    @task
    async def child():
        reference = await child_effect()
        raise ValueError("child rejected", reference)

    async def workflow():
        return await child()

    for _ in range(2):
        async with Workflow("s14-child-failure", workflow, storage=history) as reopened:
            with pytest.raises(ValueError) as caught:
                await asyncio.wait_for(reopened, 3)
            assert caught.value.args == ("child rejected", "child-12")
    assert effects == ["child effect"]


@pytest.mark.asyncio
async def test_accepted_external_action_nested_effect_and_root_outcome_reopen():
    # S14 external-interaction scenario: the host accepts an advertised action,
    # whose nested recorded effect contributes to the final root result. Reopening
    # retrieves the terminal result without resubmitting the accepted input.
    history = ListHistory()
    effects = []

    @step
    async def persist_request(request_id):
        effects.append(request_id)
        return {"receipt": f"receipt:{request_id}"}

    async def service():
        async with Queue(None, "completion") as completion:
            async def accept(request_id):
                receipt = await persist_request(request_id)
                await completion.put(request_id)
                return receipt

            async with Action(None, "accept", accept):
                request_id = await completion.get()
            return {"status": "accepted", "request": request_id}

    async with Workflow("s14-action", service, storage=history) as first:
        async with first.resource_stream([None]) as stream:
            view = await asyncio.wait_for(anext(stream), 3)
            while (None, "accept") not in view.actions:
                view = await asyncio.wait_for(anext(stream), 3)
        action_result = await asyncio.wait_for(first.invoke_action(None, "accept", "req-31"), 3)
        assert action_result == {"receipt": "receipt:req-31"}
        assert await asyncio.wait_for(first, 3) == {"status": "accepted", "request": "req-31"}

    async with Workflow("s14-action", service, storage=history) as reopened:
        assert await asyncio.wait_for(reopened, 3) == {"status": "accepted", "request": "req-31"}
    assert effects == ["req-31"]


@pytest.mark.asyncio
async def test_successful_and_failed_terminal_outcomes_survive_repeated_reopening():
    # S14 repeated-terminal scenario: retained success and failure histories are
    # reopened multiple times, checking stable public outcomes and effect counts.
    success_history, failure_history = ListHistory(), ListHistory()
    effects = []

    @step
    async def record_success():
        effects.append("success")
        return {"done": True}

    @step
    async def record_failure():
        effects.append("failure")
        return "witness"

    async def succeeds():
        return await record_success()

    async def fails():
        witness = await record_failure()
        raise ArithmeticError("terminal", witness)

    for _ in range(3):
        async with Workflow("s14-repeat-success", succeeds, storage=success_history) as success:
            assert await asyncio.wait_for(success, 3) == {"done": True}
        async with Workflow("s14-repeat-failure", fails, storage=failure_history) as failure:
            with pytest.raises(ArithmeticError) as caught:
                await asyncio.wait_for(failure, 3)
            assert caught.value.args == ("terminal", "witness")

    assert effects == ["success", "failure"]

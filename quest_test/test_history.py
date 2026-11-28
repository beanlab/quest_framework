"""Keyed history contract and real workflow recovery across supported backends."""
import asyncio
import os
from uuid import uuid4

import pytest
import pytest_asyncio

from quest import (
    Action, FileSystemHistory, ListHistory, LocalFileSystemBlobStorage,
    PersistentHistory, State, Workflow, step,
)
from testing_utils import Gate, wait_for_gate, snapshot_matching


@pytest.mark.asyncio
async def test_filesystem_history_defers_io_and_caches_until_reload(tmp_path):
    # Scenario HI05: constructing/loading an absent history creates no files;
    # an existing instance observes external commits only after explicit reload.
    root = tmp_path / 'missing' / 'histories'
    first = FileSystemHistory('../opaque/☃', root)
    assert not root.exists()
    await first.load()
    assert first.snapshot() == ()
    assert not root.exists()

    # A second instance commits independently; snapshots remain loaded views.
    second = FileSystemHistory('../opaque/☃', root)
    added = await second.apply(append=({'nested': [1, None, True]},))
    assert first.snapshot() == ()
    await first.load()
    before = first.snapshot()
    assert before == added
    await second.clear()
    assert first.snapshot() == before
    await first.load()
    assert first.snapshot() == ()
    assert before == added
    assert len(list(root.iterdir())) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('legacy_first', [True, False], ids=['legacy-to-direct', 'direct-to-legacy'])
async def test_filesystem_history_retains_legacy_document_compatibility(tmp_path, legacy_first):
    # Scenario HI06: both public histories can reopen and update the same file,
    # preserving opaque keys, JSON values and namespace encoding in either direction.
    namespace = '../shared/☃'
    legacy = PersistentHistory(namespace, LocalFileSystemBlobStorage(tmp_path))
    direct = FileSystemHistory(namespace, tmp_path)
    writer, reader = (legacy, direct) if legacy_first else (direct, legacy)
    await writer.load()
    original = await writer.apply(append=({'unicode': 'café', 'items': [None, True, 2.5]},))
    await reader.load()
    assert reader.snapshot() == original

    # Replace through the other API, then reconstruct the original loaded view.
    replacement = await reader.apply(append=('replacement',), remove=(original[0].key,))
    await writer.load()
    assert writer.snapshot() == replacement
    assert len(list(tmp_path.iterdir())) == 1


@pytest.mark.asyncio
async def test_filesystem_history_failed_json_write_preserves_file_and_cleans_temp(tmp_path):
    # Scenario HI07: a real serialization failure leaves the previous committed
    # document readable and removes the unfinished temporary file.
    history = FileSystemHistory('serialization', tmp_path)
    await history.load()
    committed = await history.apply(append=({'saved': [1]},))
    files_before = set(tmp_path.iterdir())

    # Fail during JSON encoding, then reload before using the history again.
    with pytest.raises(TypeError):
        await history.apply(append=(object(),))
    assert set(tmp_path.iterdir()) == files_before
    await history.load()
    assert history.snapshot() == committed
    reopened = FileSystemHistory('serialization', tmp_path)
    await reopened.load()
    assert reopened.snapshot() == committed


@pytest_asyncio.fixture(params=['list', 'filesystem', 'sqlite', 'postgres'])
async def histories(request, tmp_path):
    namespace = 'history-test-' + uuid4().hex
    engine = None
    created = []
    if request.param == 'list':
        shared = {}

        def construct(name):
            return shared.setdefault(name, ListHistory())
    elif request.param == 'filesystem':
        def construct(name):
            return FileSystemHistory(name, tmp_path)
    else:
        pytest.importorskip('sqlalchemy')
        if request.param == 'postgres':
            url = os.environ.get('QUEST_TEST_POSTGRES_URL')
            if not url:
                pytest.skip('QUEST_TEST_POSTGRES_URL not configured')
            pytest.importorskip('asyncpg')
        else:
            pytest.importorskip('aiosqlite')
            url = f'sqlite+aiosqlite:///{tmp_path / "history.db"}'
        from quest.extras.sql import SQLHistory, create_history_engine
        engine = create_history_engine(url)

        def construct(name):
            return SQLHistory(name, engine)

    def fresh(suffix='main'):
        history = construct(namespace + '-' + suffix)
        created.append(history)
        return history

    yield fresh
    # Dispose only this test's histories, never shared schemas or other namespaces.
    for history in created:
        await history.load()
        await history.clear()
    if engine is not None:
        await engine.dispose()


@pytest.mark.asyncio
async def test_history_keys_order_batches_and_reopen(histories):
    # Scenario HI01: equal unhashable values have distinct identities; a mixed
    # update removes only the selected key and persists its ordered result.
    history = histories()
    await history.load()
    first, second = await history.apply(append=({'items': [1]}, {'items': [1]}))
    before = history.snapshot()
    assert first.key != second.key
    assert first.value == second.value

    # One committed update removes by opaque key, ignoring absent/repeated keys.
    added = await history.apply(append=({'items': [2]},), remove=(first.key, first.key, 'absent'))
    assert history.snapshot() == (second, *added)
    assert before == (first, second)
    reopened = histories()
    await reopened.load()
    assert reopened.snapshot() == (second, *added)

    # Explicit disposal is idempotent and isolated from another namespace.
    other = histories('other')
    await other.load()
    other_records = await other.apply(append=('other',))
    await reopened.clear()
    await reopened.clear()
    await history.load()
    assert history.snapshot() == ()
    assert other.snapshot() == other_records


@pytest.mark.asyncio
async def test_history_pruning_gaps_bulk_delete_and_empty_reload(histories):
    # Scenario HI08: surviving high ordinals must precede later appends after
    # reload; a pruning batch larger than SQLite's legacy bind limit stays atomic.
    history = histories()
    await history.load()
    original = await history.apply(append=tuple(range(1600)))
    await history.apply(remove=tuple(record.key for record in original[:1500]))
    reopened = histories()
    await reopened.load()
    added = await reopened.apply(append=('a', 'b'), remove=(original[1501].key, 'absent'))
    expected = (original[1500], *original[1502:], *added)
    await history.load()
    assert history.snapshot() == expected

    # Removing every remaining key (not clear) and reopening permits fresh order.
    await history.apply(remove=tuple(record.key for record in expected))
    await reopened.load()
    assert reopened.snapshot() == ()
    final = await reopened.apply(append=('fresh', 'last'))
    await history.load()
    assert history.snapshot() == final


@pytest.mark.asyncio
async def test_history_serializes_concurrent_updates(histories):
    # Scenario HI02: concurrent writers return distinct committed keys and no
    # update is lost; snapshots preserve the backend's serialized commit order.
    history = histories()
    await history.load()
    results = await asyncio.gather(*(history.apply(append=([index],)) for index in range(12)))
    records = history.snapshot()
    assert len({record.key for record in records}) == 12
    assert {record.key for batch in results for record in batch} == {record.key for record in records}
    assert sorted(record.value[0] for record in records) == list(range(12))
    reopened = histories()
    await reopened.load()
    assert reopened.snapshot() == records


@pytest.mark.asyncio
async def test_history_replays_nested_step_and_external_invocation_result(histories):
    # Scenario HI03: replay prunes nested records by key and supplies the recorded
    # result without rerunning effects; external invocation still returns its result.
    gate = Gate()
    effects = []
    observed = []

    @step
    async def child():
        effects.append('child')
        return {'values': [7]}

    @step
    async def parent():
        effects.append('parent')
        return await child()

    async def workflow():
        observed.append(await parent())
        await gate.wait()
        async with State(None, 'answer', None) as answer:
            async def submit(value):
                await answer.set(value)
                return {'received': value}
            async with Action(None, 'submit', submit):
                await finish.wait()
        return 'finished'

    finish = asyncio.Event()
    # Suspend after the completed parent; fresh durable instances must load it.
    async with Workflow('history-replay', workflow, storage=histories()):
        await wait_for_gate(gate)
    gate = Gate()
    async with Workflow('history-replay', workflow, storage=histories()) as running:
        await wait_for_gate(gate)
        gate.release.set()
        async with running.resource_stream([None]) as stream:
            await snapshot_matching(stream, lambda view: (None, 'submit') in view.actions)
            request = running.invoke_action(None, 'submit', {'nested': [9]})
            assert isinstance(request, asyncio.Task)
            assert await asyncio.wait_for(request, 3) == {'received': {'nested': [9]}}
            finish.set()
            assert await asyncio.wait_for(running, 3) == 'finished'
    assert effects == ['parent', 'child']
    assert observed == [{'values': [7]}, {'values': [7]}]


@pytest.mark.asyncio
async def test_history_recovers_pending_external_request(histories):
    # Scenario HI04: a committed external request interrupted inside its body
    # is rescheduled on reopen, including nested-step recovery. Suspension must
    # not record scope-exit cleanup that would mutate history during reopen.
    gate = Gate()
    calls = []
    finish = asyncio.Event()

    @step
    async def effect(value):
        calls.append(value)
        return {'kept': value}

    async def workflow():
        async with State(None, 'confirmation', None) as confirmation:
            async def accept(value):
                result = await effect(value)
                await gate.wait()
                await confirmation.set(result)
                return result
            async with Action(None, 'accept', accept):
                await finish.wait()

    # Body entry follows durable request recording and nested-step completion.
    async with Workflow('pending-history', workflow, storage=histories()) as first:
        async with first.resource_stream([None]) as stream:
            await snapshot_matching(stream, lambda view: (None, 'accept') in view.actions)
            first.invoke_action(None, 'accept', 'ticket')
            await wait_for_gate(gate)

    # Fresh execution replays the accepted request, not its completed effect.
    gate = Gate()
    async with Workflow('pending-history', workflow, storage=histories()) as resumed:
        await wait_for_gate(gate)
        gate.release.set()
        async with resumed.resource_stream([None]) as stream:
            await snapshot_matching(
                stream, lambda view: (None, 'confirmation', {'kept': 'ticket'}) in view.state
            )
            finish.set()
            await asyncio.wait_for(resumed, 3)
    assert calls == ['ticket']

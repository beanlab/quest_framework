"""Focused real SQLite checks for storage-specific history behavior."""
import pytest
import pytest_asyncio


@pytest_asyncio.fixture
async def sql_engine(tmp_path):
    pytest.importorskip('sqlalchemy')
    pytest.importorskip('aiosqlite')
    from quest.extras.sql import create_history_engine
    path = tmp_path / 'rows.db'
    engine = create_history_engine(f'sqlite+aiosqlite:///{path}')
    assert not path.exists()
    yield engine
    await engine.dispose()


@pytest.mark.asyncio
async def test_sql_atomic_mixed_mutation_and_cache_consistency(sql_engine):
    # Scenario SQL01: a rejected append leaves removals unapplied in cache and
    # storage; a later committed mixed update preserves surviving rows in order.
    from sqlalchemy.exc import IntegrityError
    from quest.extras.sql import SQLHistory
    history = SQLHistory('main', sql_engine)
    await history.load()
    original = await history.apply(append=tuple(range(1200)))
    async with sql_engine.begin() as connection:
        await connection.exec_driver_sql('''CREATE TRIGGER reject_insert BEFORE INSERT ON quest_histories_v1
            BEGIN SELECT RAISE(ABORT, 'insert rejected'); END''')
    with pytest.raises(IntegrityError, match='insert rejected'):
        await history.apply(remove=tuple(r.key for r in original[:-1]), append=('new',))
    assert history.snapshot() == original
    await history.load()
    assert history.snapshot() == original

    async with sql_engine.begin() as connection:
        await connection.exec_driver_sql('DROP TRIGGER reject_insert')
    added = await history.apply(remove=tuple(r.key for r in original[:-1]), append=('new', 'last'))
    assert tuple(record.value for record in added) == ('new', 'last')
    assert history.snapshot() == (original[-1], *added)
    reopened = SQLHistory('main', sql_engine)
    await reopened.load()
    assert reopened.snapshot() == (original[-1], *added)
    await reopened.clear()
    await history.load()
    assert history.snapshot() == ()


@pytest.mark.asyncio
async def test_sql_namespaces_and_ordinal_gaps_survive_reload(sql_engine):
    # Scenario SQL02: opaque keyed updates in one SQL namespace preserve order
    # across gaps and reload, without affecting another namespace.
    from quest.extras.sql import SQLHistory
    history = SQLHistory('../opaque/☃', sql_engine)
    other = SQLHistory('../other/☃', sql_engine)
    await history.load()
    await other.load()
    rows = await history.apply(append=('zero', 'one', 'two', 'three'))
    await history.apply(remove=(rows[1].key, rows[3].key))
    await other.apply(append=('isolated',))

    reopened = SQLHistory('../opaque/☃', sql_engine)
    await reopened.load()
    assert tuple(record.value for record in reopened.snapshot()) == ('zero', 'two')
    later = await reopened.apply(append=('four',))
    assert tuple(record.value for record in later) == ('four',)
    await history.load()
    assert tuple(record.value for record in history.snapshot()) == ('zero', 'two', 'four')
    await other.load()
    assert tuple(record.value for record in other.snapshot()) == ('isolated',)


@pytest.mark.asyncio
async def test_sql_history_reopens_real_workflow_without_repeating_effect(sql_engine):
    # Scenario SQL03: a completed workflow reloads from durable SQL history and
    # returns its recorded result without repeating its external step effect.
    from quest import Workflow, step
    from quest.extras.sql import SQLHistory
    effects = []

    @step
    async def persist():
        effects.append('persisted')
        return {'receipt': 'sql-17'}

    async def workflow():
        return await persist()

    async with Workflow('sql-replay', workflow, storage=SQLHistory('sql-replay', sql_engine)) as first:
        assert await first == {'receipt': 'sql-17'}
    async with Workflow('sql-replay', workflow, storage=SQLHistory('sql-replay', sql_engine)) as reopened:
        assert await reopened == {'receipt': 'sql-17'}
    assert effects == ['persisted']

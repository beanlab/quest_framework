"""Real SQLite checks for atomic history mutations and cache consistency."""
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
    # A rejected append must leave removals unapplied in both cache and storage;
    # retrying must preserve surviving records and append new ones in order.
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

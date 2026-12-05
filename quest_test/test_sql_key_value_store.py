"""Targeted durability and manager integration tests for SQL key/value storage."""
import asyncio
import os
from uuid import uuid4

import pytest
import pytest_asyncio


@pytest_asyncio.fixture
async def sql_engine(tmp_path):
    pytest.importorskip("sqlalchemy")
    pytest.importorskip("aiosqlite")
    from quest.extras.sql import create_history_engine

    database = tmp_path / "quest-kv.db"
    engine = create_history_engine(f"sqlite+aiosqlite:///{database}")
    assert not database.exists()
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def postgres_engine():
    url = os.environ.get("QUEST_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("QUEST_TEST_POSTGRES_URL is not configured")
    pytest.importorskip("sqlalchemy")
    pytest.importorskip("asyncpg")
    from quest.extras.sql import create_history_engine

    engine = create_history_engine(url)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture(params=["sqlite", "postgres"])
def backend_engine(request):
    return request.getfixturevalue(
        "sql_engine" if request.param == "sqlite" else "postgres_engine"
    )


def _store(namespace, engine):
    from quest.extras.sql import SQLKeyValueStore
    return SQLKeyValueStore(namespace, engine)


@pytest_asyncio.fixture
async def namespace_cleanup(backend_engine):
    """Track and clear only namespaces allocated by the current test."""
    kv_namespaces = set()
    history_namespaces = set()

    def track(namespace, *, history=False):
        (history_namespaces if history else kv_namespaces).add(namespace)
        return namespace

    yield track

    from quest.extras.sql import SQLHistory
    for namespace in history_namespaces:
        await SQLHistory(namespace, backend_engine).clear()
    for namespace in kv_namespaces:
        store = _store(namespace, backend_engine)
        for key, _ in await store.items():
            await store.remove(key)


@pytest.mark.asyncio
async def test_sql_kv_commits_json_values_and_reopens_without_load(backend_engine, namespace_cleanup):
    # Scenario KVSQL01: committed values, including null and nested JSON, are
    # discovered by a fresh store without a load API or reused Python cache.
    namespace = namespace_cleanup(f"kv-{uuid4()}")
    value = {"nested": [None, True, 7, 2.5, "café", {"empty": []}]}
    store = _store(namespace, backend_engine)

    await store.put("null", None)
    await store.put("nested/key", value)
    assert await store.has_key("null")
    assert dict(await store.items()) == {"null": None, "nested/key": value}

    reopened = _store(namespace, backend_engine)
    assert await reopened.has_key("nested/key")
    assert dict(await reopened.items()) == {"null": None, "nested/key": value}
    await reopened.put("nested/key", {"replacement": [1, {"ok": False}]})
    snapshot = await reopened.items()
    assert dict(snapshot)["nested/key"] == {"replacement": [1, {"ok": False}]}
    # Mutating the caller's value or a retrieved snapshot cannot mutate storage.
    value["nested"].append("caller mutation")
    dict(snapshot)["nested/key"]["replacement"].append("snapshot mutation")
    assert dict(await _store(namespace, backend_engine).items())["nested/key"] == {
        "replacement": [1, {"ok": False}]
    }


@pytest.mark.asyncio
async def test_sql_kv_concurrent_writes_and_namespace_isolation(backend_engine, namespace_cleanup):
    # Scenario KVSQL02: concurrent writes serialize safely per instance; an
    # overwrite and deletion in one namespace leave the other untouched.
    namespace = namespace_cleanup(f"kv-{uuid4()}")
    other_namespace = namespace_cleanup(f"kv-{uuid4()}")
    store = _store(namespace, backend_engine)
    other = _store(other_namespace, backend_engine)

    await asyncio.gather(*(store.put(str(i), {"value": i}) for i in range(24)))
    await store.put("shared", {"version": 1})
    await other.put("shared", {"version": "other namespace"})
    await store.put("shared", {"version": 2})
    await store.remove("missing")
    await store.remove("shared")
    await store.remove("shared")

    assert dict(await _store(namespace, backend_engine).items()) == {
        str(i): {"value": i} for i in range(24)
    }
    assert dict(await _store(other_namespace, backend_engine).items()) == {
        "shared": {"version": "other namespace"}
    }


@pytest.mark.asyncio
async def test_sql_kv_reopens_after_engine_recreation_without_constructor_io(tmp_path):
    # Scenario KVSQL00: construction performs no database I/O; committed data is
    # visible after both the store and caller-owned AsyncEngine are recreated.
    pytest.importorskip("sqlalchemy")
    pytest.importorskip("aiosqlite")
    from quest.extras.sql import create_history_engine

    database = tmp_path / "fresh-engine.db"
    url = f"sqlite+aiosqlite:///{database}"
    namespace = f"kv-{uuid4()}"
    first_engine = create_history_engine(url)
    try:
        store = _store(namespace, first_engine)
        assert not database.exists()
        await store.put("key", {"durable": True})
    finally:
        await first_engine.dispose()

    second_engine = create_history_engine(url)
    try:
        assert dict(await _store(namespace, second_engine).items()) == {
            "key": {"durable": True}
        }
    finally:
        await second_engine.dispose()


@pytest.mark.asyncio
async def test_sql_kv_namespaces_can_initialize_concurrently(sql_engine):
    # Scenario KVSQL06: independent namespaces first used together on an empty
    # SQLite database do not race into duplicate table creation or lose writes.
    namespaces = [f"kv-{uuid4()}" for _ in range(5)]
    results = await asyncio.gather(
        *(_store(name, sql_engine).put('key', i) for i, name in enumerate(namespaces)),
        return_exceptions=True,
    )
    assert results == [None] * len(namespaces)
    for i, name in enumerate(namespaces):
        assert dict(await _store(name, sql_engine).items()) == {'key': i}


@pytest.mark.asyncio
async def test_sql_kv_failed_json_write_retains_committed_value(sql_engine):
    # Scenario KVSQL03: a non-JSON replacement fails before publication, and
    # the prior committed value remains visible after a fresh SQL read.
    from sqlalchemy.exc import StatementError

    namespace = f"kv-{uuid4()}"
    store = _store(namespace, sql_engine)
    await store.put("retained", {"committed": [1, 2]})
    with pytest.raises(StatementError):
        await store.put("retained", {"not-json": object()})

    assert dict(await _store(namespace, sql_engine).items()) == {
        "retained": {"committed": [1, 2]}
    }


@pytest.mark.asyncio
async def test_sql_kv_rejects_incompatible_existing_schema_without_modifying_it(sql_engine):
    # Scenario KVSQL04: an incompatible pre-existing table is rejected; its
    # sentinel row and schema remain untouched rather than being migrated.
    namespace = f"kv-{uuid4()}"
    async with sql_engine.begin() as connection:
        await connection.exec_driver_sql(
            "CREATE TABLE quest_key_values_v1 (legacy TEXT NOT NULL)"
        )
        await connection.exec_driver_sql(
            "INSERT INTO quest_key_values_v1 (legacy) VALUES ('preserve-me')"
        )

    with pytest.raises(ValueError, match="schema|Incompatible|incompatible"):
        await _store(namespace, sql_engine).items()

    async with sql_engine.connect() as connection:
        rows = (await connection.exec_driver_sql(
            "SELECT legacy FROM quest_key_values_v1"
        )).all()
        columns = (await connection.exec_driver_sql(
            "PRAGMA table_info(quest_key_values_v1)"
        )).all()
    assert rows == [("preserve-me",)]
    assert [column[1] for column in columns] == ["legacy"]


@pytest.mark.asyncio
async def test_workflow_manager_resumes_and_cleans_sql_registration_and_history(backend_engine, namespace_cleanup):
    # Scenario KVSQL05: a real manager reopens registration/history through fresh
    # SQL store objects on a shared engine; the completed recorded effect is not
    # repeated, and normal terminal cleanup deletes both SQL records and history.
    from quest import NoOpSerializer, WorkflowManager, step
    from quest.extras.sql import SQLHistory

    manager_namespace = namespace_cleanup(f"manager-{uuid4()}")
    namespace_cleanup(f"{manager_namespace}:workflow-1", history=True)
    effects = []
    reached_wait = asyncio.Event()
    release = asyncio.Event()

    @step
    async def recorded_effect():
        effects.append("effect")
        return {"receipt": "durable"}

    async def workflow():
        result = await recorded_effect()
        reached_wait.set()
        await release.wait()
        return result

    def make_manager():
        return WorkflowManager(
            lambda kind: workflow,
            lambda workflow_id: SQLHistory(f"{manager_namespace}:{workflow_id}", backend_engine),
            _store(manager_namespace, backend_engine),
            NoOpSerializer(),
        )

    async with make_manager() as first:
        await first.start_workflow("workflow-1", "workflow")
        await asyncio.wait_for(reached_wait.wait(), 5)

    assert await _store(manager_namespace, backend_engine).has_key("workflow-1")
    reached_wait = asyncio.Event()
    release = asyncio.Event()
    async with make_manager() as reopened:
        await asyncio.wait_for(reached_wait.wait(), 5)
        assert effects == ["effect"]
        release.set()
        async with asyncio.timeout(5):
            while await _store(manager_namespace, backend_engine).has_key("workflow-1"):
                await asyncio.sleep(0.01)

    assert effects == ["effect"]
    assert not await _store(manager_namespace, backend_engine).has_key("workflow-1")
    history = SQLHistory(f"{manager_namespace}:workflow-1", backend_engine)
    await history.load()
    assert history.snapshot() == ()

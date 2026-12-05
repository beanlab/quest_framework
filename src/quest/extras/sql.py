"""Optional async SQLAlchemy histories and KV stores (SQLite and PostgreSQL).

Applications own the AsyncEngine and must dispose it. History and manager KV
stores can share an engine, but remain separate storage interfaces. One owner
per namespace; these backends do not provide distributed workflow locking.
"""
import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
from uuid import uuid4

try:
    from sqlalchemy import (
        BigInteger, Column, Index, JSON, MetaData, String, Table,
        delete, inspect, insert, select,
    )
    from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
    from sqlalchemy.schema import CreateTable
except ImportError as error:
    raise ImportError("SQL storage requires quest.py[sql] and an async database driver.") from error

from ..core.history import HistoryRecord
from ..persistence import JSONValue, KeyValueStore, ListHistory

_metadata = MetaData()
# Retain the document backend's name so old data cannot silently disappear when
# opening a database. This is a clean format break, not an automatic migration.
_histories = Table(
    'quest_histories_v1', _metadata,
    Column('namespace', String, primary_key=True),
    Column('key', String, primary_key=True),
    Column('ordinal', BigInteger, nullable=False),
    Column('payload', JSON, nullable=False),
)
Index('quest_histories_v1_order', _histories.c.namespace, _histories.c.ordinal, unique=True)
_key_values = Table(
    'quest_key_values_v1', _metadata,
    Column('namespace', String, primary_key=True),
    Column('key', String, primary_key=True),
    Column('payload', JSON, nullable=False),
)
_DELETE_CHUNK = 500  # Plus namespace: below even SQLite's legacy 999 bind limit.


def _validate_schema(connection):
    inspector = inspect(connection)
    columns = {column['name']: column for column in inspector.get_columns(_histories.name)}
    primary = inspector.get_pk_constraint(_histories.name)['constrained_columns']
    indexes = inspector.get_indexes(_histories.name)
    compatible = (
        columns.keys() == {'namespace', 'key', 'ordinal', 'payload'}
        and primary == ['namespace', 'key']
        and all(not column['nullable'] for column in columns.values())
        and all(isinstance(columns[name]['type'], type_) for name, type_ in (
            ('namespace', String), ('key', String), ('ordinal', BigInteger), ('payload', JSON),
        ))
        and any(index['column_names'] == ['namespace', 'ordinal'] and index['unique']
                for index in indexes)
    )
    if not compatible:
        raise ValueError('Incompatible Quest history schema; explicit migration required')


def _validate_key_value_schema(connection):
    inspector = inspect(connection)
    columns = {column['name']: column for column in inspector.get_columns(_key_values.name)}
    primary = inspector.get_pk_constraint(_key_values.name)['constrained_columns']
    compatible = (
        columns.keys() == {'namespace', 'key', 'payload'}
        and primary == ['namespace', 'key']
        and all(not column['nullable'] for column in columns.values())
        and all(isinstance(columns[name]['type'], type_) for name, type_ in (
            ('namespace', String), ('key', String), ('payload', JSON),
        ))
    )
    if not compatible:
        raise ValueError('Incompatible Quest key/value schema; explicit migration required')


def create_history_engine(url: str, **options) -> AsyncEngine:
    """Build a caller-owned engine for either store, e.g. sqlite+aiosqlite:///quest.db.

    PostgreSQL URLs use postgresql+asyncpg://. Drivers are optional extras.
    """
    return create_async_engine(url, **options)


class SQLHistory[T](ListHistory[T]):
    """Transactional record rows with a cached synchronous snapshot.

    Call load before use; it creates/validates the table and loads rows in durable
    ordinal order. Legacy document tables are rejected without altering data.
    Appends serialize only new payloads; pruning deletes only requested keys.
    """

    def __init__(self, namespace: str, engine: AsyncEngine):
        super().__init__()
        self._namespace = namespace
        self._engine = engine
        self._next_ordinal = 0

    async def load(self) -> None:
        async with self._lock:
            async with self._engine.begin() as connection:
                # Validate existing tables before attempting any schema creation.
                if await connection.run_sync(lambda conn: inspect(conn).has_table(_histories.name)):
                    await connection.run_sync(_validate_schema)
                else:
                    await connection.run_sync(lambda conn: _histories.create(conn))
                    await connection.run_sync(_validate_schema)
                rows = (await connection.execute(
                    select(_histories.c.key, _histories.c.ordinal, _histories.c.payload)
                    .where(_histories.c.namespace == self._namespace)
                    .order_by(_histories.c.ordinal)
                )).all()
            self._records = tuple(HistoryRecord(key, value) for key, _, value in rows)
            # Gaps after pruning make row count unsafe. Empty histories may restart
            # at zero: ordinals order live records, while UUID keys provide identity.
            self._next_ordinal = rows[-1].ordinal + 1 if rows else 0

    async def apply(self, *, append=(), remove=()) -> tuple[HistoryRecord[T], ...]:
        async with self._lock:
            removed = set(remove)
            added = tuple(HistoryRecord(uuid4().hex, deepcopy(value)) for value in append)
            records = tuple(record for record in self._records if record.key not in removed) + added
            async with self._engine.begin() as connection:
                keys = tuple(removed)
                for start in range(0, len(keys), _DELETE_CHUNK):
                    await connection.execute(delete(_histories).where(
                        _histories.c.namespace == self._namespace,
                        _histories.c.key.in_(keys[start:start + _DELETE_CHUNK]),
                    ))
                if added:
                    await connection.execute(insert(_histories), [
                        dict(namespace=self._namespace, key=record.key,
                             ordinal=self._next_ordinal + index, payload=record.value)
                        for index, record in enumerate(added)
                    ])
            self._records = records
            self._next_ordinal += len(added)
            return deepcopy(added)

    async def clear(self) -> None:
        async with self._lock:
            async with self._engine.begin() as connection:
                await connection.execute(delete(_histories).where(
                    _histories.c.namespace == self._namespace,
                ))
            self._records = ()
            self._next_ordinal = 0


class SQLKeyValueStore(KeyValueStore):
    """Transactional JSON rows keyed by namespace and opaque string key.

    Construction performs no I/O. The first operation creates or validates the
    KV table; incompatible existing schemas are rejected without migration.
    Reads query SQL directly, so no explicit load or cache invalidation is needed.
    Each operation owns a short transaction and serializes access on this instance.
    The caller owns the engine and can share it with SQLHistory.
    """

    def __init__(self, namespace: str, engine: AsyncEngine):
        self._namespace = namespace
        self._engine = engine
        self._lock = asyncio.Lock()
        self._initialized = False

    @asynccontextmanager
    async def _transaction(self):
        async with self._lock:
            async with self._engine.begin() as connection:
                if not self._initialized:
                    await connection.execute(CreateTable(_key_values, if_not_exists=True))
                    await connection.run_sync(_validate_key_value_schema)
                yield connection
            # Publish setup only after the transaction has committed successfully.
            self._initialized = True

    def _key_filter(self, key: str):
        return (
            _key_values.c.namespace == self._namespace,
            _key_values.c.key == key,
        )

    async def put(self, key: str, value: JSONValue) -> None:
        payload = deepcopy(value)
        async with self._transaction() as connection:
            # A transactional replacement avoids dialect-specific upsert APIs.
            # Exclusive namespace ownership and the instance lock serialize puts.
            await connection.execute(delete(_key_values).where(*self._key_filter(key)))
            await connection.execute(insert(_key_values).values(
                namespace=self._namespace, key=key, payload=payload,
            ))

    async def remove(self, key: str) -> None:
        async with self._transaction() as connection:
            await connection.execute(delete(_key_values).where(*self._key_filter(key)))

    async def has_key(self, key: str) -> bool:
        async with self._transaction() as connection:
            result = await connection.execute(
                select(_key_values.c.key).where(*self._key_filter(key))
            )
            return result.first() is not None

    async def items(self) -> list[tuple[str, JSONValue]]:
        async with self._transaction() as connection:
            rows = (await connection.execute(
                select(_key_values.c.key, _key_values.c.payload)
                .where(_key_values.c.namespace == self._namespace)
            )).all()
            return [(key, payload) for key, payload in rows]

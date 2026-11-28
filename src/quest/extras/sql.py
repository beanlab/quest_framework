"""Optional async SQLAlchemy row histories (SQLite and PostgreSQL).

Applications own the AsyncEngine and must dispose it. One owner per namespace;
this backend does not provide distributed workflow locking. Manager persistence
and lifecycle are deliberately separate from this history interface.
"""
from copy import deepcopy
from uuid import uuid4

try:
    from sqlalchemy import (
        BigInteger, Column, Index, JSON, MetaData, String, Table,
        delete, inspect, insert, select,
    )
    from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
except ImportError as error:
    raise ImportError("SQL histories require quest.py[sql] and an async database driver.") from error

from ..core.history import HistoryRecord
from ..persistence import ListHistory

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


def create_history_engine(url: str, **options) -> AsyncEngine:
    """Build a caller-owned engine, e.g. sqlite+aiosqlite:///quest.db.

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
                    await connection.run_sync(_metadata.create_all)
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

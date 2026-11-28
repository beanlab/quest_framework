from collections.abc import Collection, Sequence
from dataclasses import dataclass
from typing import Protocol, TypeVar

T = TypeVar('T')


@dataclass(frozen=True)
class HistoryRecord[T]:
    """A stored value and its opaque storage key, distinct from a step/task ID."""

    key: str
    value: T


class History[T](Protocol):
    """Persistence interface for execution history.

    Represents one ordered history, not manager registration or lifecycle state.
    Implementations own storage details; the core decides which records to prune.
    An in-memory implementation can satisfy the same contract without a database.
    """

    async def load(self) -> None:
        """Load committed records before use, or refresh after suspension.

        Loading must not overlap mutations. Construction itself performs no I/O.
        """
        ...

    def snapshot(self) -> tuple[HistoryRecord[T], ...]:
        """Return the loaded records in durable order, without storage I/O.

        The snapshot's membership/order is stable across later mutations.
        Callers must treat record values as read-only.
        """
        ...

    async def apply(
            self,
            *,
            append: Sequence[T] = (),
            remove: Collection[str] = (),
    ) -> tuple[HistoryRecord[T], ...]:
        """Atomically append values and remove records by storage key.

        Return the appended records, with implementation-assigned unique keys,
        in input order. Surviving records retain their relative order; appended
        records follow them. Removing an absent key is harmless.

        Serialize concurrent mutations of this history. Return only after the
        whole update is committed and reflected in the loaded view; snapshots
        must never expose a partial update. Failed or uncertain commits raise;
        the caller must stop execution and reload before using this history again.

        Examples:
            append: await history.apply(append=(entry,))
            prune: await history.apply(remove=obsolete_keys)
            complete a step: await history.apply(
                append=(outcome,), remove=obsolete_keys
            )

        Only already-known changes can share an update. Execution cannot proceed
        past a record-before-act boundary until this operation returns.
        """
        ...

    async def clear(self) -> None:
        """Atomically delete all records, with the same commit rules as apply.

        Reserved for explicit disposal, not automatic workflow completion.
        """
        ...  # TODO - this method may be unnecessary. Determine after WorkflowManager refactor is complete.

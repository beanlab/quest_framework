from copy import deepcopy
from typing import Any, TypedDict

from .history import History, HistoryRecord
from .suspension import raise_suspension
from .utils import get_current_timestamp
from ..logs import quest_logger


class LedgerEntry(TypedDict):
    entry_type: str
    timestamp: str
    task_id: str
    entry_id: str  # step id, resource id, etc.
    data: Any


class Ledger:
    def __init__(self, history: History[LedgerEntry]):
        self._history = history

    async def add_record(self, task_id, entry_type: str, entry_id: str, data):
        quest_logger.debug('ADD_RECORD %s %s %s %s', task_id, entry_type, entry_id, data)
        try:
            await self._history.apply(append=(LedgerEntry(
                entry_type=entry_type,
                timestamp=get_current_timestamp().isoformat(),
                task_id=task_id,
                entry_id=entry_id,
                data=data
            ),))
        except BaseException as ex:
            raise_suspension(ex)

    async def get_records(self) -> tuple[HistoryRecord[LedgerEntry], ...]:
        return deepcopy(self._history.snapshot())

    async def remove_records(self, records_to_remove):
        await self._history.apply(remove=tuple(record.key for record in records_to_remove))

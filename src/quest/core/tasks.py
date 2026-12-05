import asyncio
from asyncio import Task
from functools import wraps

from .ledger import Ledger
from .replay_stream import ReplayStream
from .record_types import TASK_COMPLETE, TASK_START
from .suspension import suspend_task
from .unique_ids import UniqueIdHandler
from .utils import get_function_name
from ..logs import quest_logger


# external replay:
# - there are possibly multiple threads interacting with the same resource
# - if a resource is published, external parties can interact with it
# - I need to make sure the external event is replayed at the right time
#   - i.e. when the appropriate thread is ready to observe the result
#
#  E   A   B
#  2   .   .
#  .   3   .
#  .   . ->2
#  .   . ->3
#
# Guidelines
# - external events do not have a workflow thread
# - the sequence of external events is on the resource, not on the thread
# - so a given thread can't interact with a resource until the events from other threads have processed
#
# Strategy
# - break up the history into resource sequences
# - advance each resource queue as threads interact
# - when an external event is next in the sequence, replay it


class TaskManager:
    def __init__(self, ledger: Ledger, unique_id_handler: UniqueIdHandler,
                 replay_stream: ReplayStream):
        self._unique_id_handler = unique_id_handler
        self._ledger = ledger
        self._replay_stream = replay_stream

        # We keep track of all open tasks so we can properly suspend them
        self._open_tasks: list[Task] = []

    def start_task(self, parent_task_id, func, args, kwargs, task_name: str | None,
                   task_factory=asyncio.create_task):
        task_id = task_name or self._unique_id_handler.get_unique_id(parent_task_id, get_function_name(func))
        quest_logger.debug(f'Requested {task_id} start')

        @wraps(func)
        async def _func(*a, **kw):
            quest_logger.debug(f'Starting task {task_id}')

            if (next_record := await self._replay_stream.get_next_record(task_id)) is None:
                await self._ledger.add_record(
                    task_id=task_id,
                    entry_type=TASK_START,
                    entry_id=task_id + '.start',
                    data=None
                )
            else:
                with next_record as record:
                    assert record['entry_type'] == TASK_START
                    assert record['task_id'] == task_id

            result = await func(*a, **kw)

            if (next_record := await self._replay_stream.get_next_record(task_id)) is None:
                await self._ledger.add_record(
                    task_id=task_id,
                    entry_type=TASK_COMPLETE,
                    entry_id=task_id + '.complete',
                    data=None
                )

            else:
                with next_record as record:
                    assert record['entry_type'] == TASK_COMPLETE, str(record)
                    assert record['task_id'] == task_id, str(record)

            quest_logger.debug(f'Completing task {task_id}')

            return result

        task = task_factory(
            _func(*args, **kwargs),
            name=task_id,
        )

        self._unique_id_handler.start_prefix(task_id)
        self._open_tasks.append(task)
        quest_logger.debug('Open tasks: %s', self._open_tasks)
        task.add_done_callback(lambda t: self._open_tasks.remove(t) if t in self._open_tasks else None)

        return task

    def signal_suspend(self, cause=None):
        # Cancelling these in reverse order is important
        # If a parent thread cancels, it will cancel a child.
        # We want to be the one that cancels every task,
        #  so we cancel the children before the parents.
        # We need to be the party that issues the cancel
        #  because a CancellationError instance is only observed once
        # We pass a specific arg to the CancellationError to show that it is a suspension
        #  but asyncio.Task raises a NEW CancellationError if you await the cancelled Task
        #  a second time.
        # This means that the original CancellationError is swallowed as it moves up the stack
        #  being replaced by a generic CancellationError
        quest_logger.debug('Signalling suspend to %s', self._open_tasks)
        for task in list(reversed(self._open_tasks)):
            if not (task.done() or task.cancelled() or task.cancelling()):
                quest_logger.debug(f'Suspending task %s because of %s', task.get_name(), cause)
                suspend_task(task, cause)

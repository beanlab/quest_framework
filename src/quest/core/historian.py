import asyncio
import contextvars
from contextvars import ContextVar
from functools import wraps
from typing import Callable

from .history import History, HistoryRecord
from .ledger import Ledger, LedgerEntry
from .pruning import prune
from .replay_stream import ReplayStream
from .resources import ResourceManager
from .serializer import NoOpSerializer
from .serializer import StepSerializer
from .signal_handling import track_workflow, untrack_workflow
from .step_handler import StepHandler
from .suspension import is_suspension, is_interrupt_suspension
from .tasks import TaskManager
from .unique_ids import UniqueIdHandler
from .utils import get_function_name
from ..logs import current_task_id, quest_logger
from ..persistence import ListHistory

historian_context = ContextVar('historian')


def find_historian() -> 'Historian':
    return historian_context.get()


def logged(func):
    @wraps(func)
    def wrapped_with_logs(*args, **kwargs):
        quest_logger.debug('CALL %s(%s, %s)', get_function_name(func), args, kwargs)
        result = func(*args, **kwargs)
        quest_logger.debug('RETURN %s(%s, %s) -> %s', get_function_name(func), args, kwargs, result)
        return result

    return wrapped_with_logs


def alogged(func):
    @wraps(func)
    async def wrapped_with_logs(*args, **kwargs):
        quest_logger.debug('CALL %s(%s, %s)', get_function_name(func), args, kwargs)
        result = await func(*args, **kwargs)
        quest_logger.debug('RETURN %s(%s, %s) -> %s', get_function_name(func), args, kwargs, result)
        return result

    return wrapped_with_logs


class Historian:
    """Invokes a workflow durably while exposing the dynamic workflow resource API"""

    # Historian's job is to take a function and a ledger
    #  and replay what needs to be replayed and run what needs to run
    # It is the interface to the running workflow, where steps, tasks, and resources
    #  are registered and accessed

    def __init__(
            self,
            workflow_id: str,
            func: Callable,
            *args,
            serializer: StepSerializer = NoOpSerializer(),
            storage: History[LedgerEntry] = None,
            **kwargs
    ):
        # public for `alias`
        self.workflow_id = workflow_id
        self.external_task_id = self.workflow_id + '.external'

        self._func = func
        self._args = args
        self._kwargs = kwargs
        self._storage = storage if storage is not None else ListHistory()
        self._serializer = serializer

    async def __aenter__(self):
        self._unique_id_handler = UniqueIdHandler()
        await self._storage.load()
        self._ledger = Ledger(self._storage)
        await prune(self._ledger)
        history = await self._ledger.get_records()
        self._external_events = [event for event in history if event.value['entry_type'] == 'invoke']
        self._other_events = [event for event in history if event.value['entry_type'] != 'invoke']
        self._replay_stream = ReplayStream(self._other_events)
        self._step_handler = StepHandler(self._ledger, self._unique_id_handler, self._replay_stream, self._serializer)
        self._task_manager = TaskManager(self._ledger, self._unique_id_handler, self._replay_stream)
        self._resource_manager = ResourceManager(self._ledger, self._replay_stream)

        track_workflow(self)

        # We don't await the task because we want to decouple
        # the parent task from the workflow work,
        # allowing them to run independently
        self.workflow_task: asyncio.Task = self.run()
        self._workflow_complete = False

        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        quest_logger.debug('Exiting historian: %s %s', exc_type, exc_val)
        # We are outside the historian's tracked world
        #  and are now exiting the Historian `with` context.
        # If the workflow is complete, we have nothing to do.
        # If the workflow is not yet complete, we want the Historian to suspend.
        if not self._workflow_complete:
            quest_logger.debug('Workflow %s not complete; suspending', self.workflow_id)
            self.signal_suspend()

        untrack_workflow(self)

        # Reconvert SIGINT back into the interrupt the outside world expected
        if is_interrupt_suspension(exc_val):
            quest_logger.debug('Converting cancellation back to SIGINT')
            raise KeyboardInterrupt from exc_val

        # Swallow regular suspensions as the Historian is their boundary
        #  and the Historian is now exiting
        if exc_val and is_suspension(exc_val):
            quest_logger.debug('Swallowing suspension for %s', self.workflow_id)
            return True

    def __await__(self):
        return self.workflow_task.__await__()

    def _get_current_task_id(self):
        return current_task_id.get(self.workflow_id)

    # Versioning of code
    @logged
    def when(self):
        return self._replay_stream.when()

    # Steps
    @alogged
    async def run_step(self, func_name, func: Callable, *args, **kwargs):
        task_id = self._get_current_task_id()
        return await self._step_handler.run_step(task_id, func_name, func, *args, **kwargs)

    # Resources
    @alogged
    async def set_state(self, ident, name, value, external):
        return await self._resource_manager.set_state(self._get_current_task_id(), ident, name, value, external)

    @alogged
    async def get_state(self, ident, name):
        return await self._resource_manager.get_state(self._get_current_task_id(), ident, name)

    @alogged
    async def remove_state(self, ident, name):
        return await self._resource_manager.delete_state(self._get_current_task_id(), ident, name)

    @alogged
    async def add_action(self, ident, name, action_func, external):
        return await self._resource_manager.add_action(self._get_current_task_id(), ident, name, action_func, external)

    @alogged
    async def remove_action(self, ident, name):
        return await self._resource_manager.remove_action(self._get_current_task_id(), ident, name)

    @alogged
    async def invoke_action(self, ident, name, *args, **kwargs):
        if not self._resource_manager.has_action(ident, name, external=False):
            raise ValueError(ident, name)

        return await self._resource_manager.invoke_action(self._get_current_task_id(), ident, name, *args, **kwargs)

    @logged
    def external_invoke_action(self, ident, name, *args, **kwargs) -> asyncio.Task:
        # This is the function that should be called from tasks that are not managed by the Historian
        if not self._resource_manager.has_action(ident, name, external=True):
            raise ValueError(ident, name)

        action_id = self._unique_id_handler.get_unique_id(self.external_task_id, name)

        async def record_and_invoke():
            await self._ledger.add_record(
                self.external_task_id, 'invoke', action_id,
                (action_id, ident, name, args, kwargs)
            )
            return await self._external_invoke_action(action_id, ident, name, args, kwargs)

        # Preserve the synchronous Task-returning public API and its result.
        # The action cannot start until its request has committed.
        return asyncio.create_task(record_and_invoke(), name=action_id + '.submit')

    def _external_invoke_action(self, action_id, ident, name, args, kwargs) -> asyncio.Task:
        async def action(*_args, **_kwargs):
            return await self._resource_manager.invoke_action(
                *_args, **_kwargs
            )

        action.__name__ = name

        quest_logger.debug(f'External event starting: %s %s %s', action_id, ident, name)
        task = self.start_task(
            action,
            (action_id, ident, name, *args),
            kwargs,
            task_name=action_id
        )
        return task

    async def _external_action_handler(self, external_action_records: list[HistoryRecord[LedgerEntry]]):
        # In live play, external events come from other tasks
        # During replay, we need to perform these actions again
        # Most events in the ledger are encountered through the natural flow of the code in replay.
        #  In these cases, we simply confirm that the event happening matches what was written in the ledger.
        # However, the external events are not triggered through the workflow code, so we can't rely on workflow
        #  code to invoke the events at the right times.
        # Instead, we use the ledger to identify when external events happened and replay them.
        # So, this method looks through the ledger for records created by `invoke_external_action` to replay them.
        try:
            for record in external_action_records:
                action_id, identity, name, args, kwargs = record.value['data']
                self._external_invoke_action(action_id, identity, name, args, kwargs)

        except Exception:
            quest_logger.exception('Error in _external_handler')
            raise

    @logged
    def get_resource_stream(self, identities: list[str]):
        return self._resource_manager.resource_stream(identities)

    # Tasks
    @logged
    def start_task(self, func, args, kwargs, task_name=None, task_factory=asyncio.create_task) -> asyncio.Task:
        # Normally, we generate the new task name ourselves, but the main and external event tasks will supply their own

        # Usually, we want normal asyncio tasks. However, the external event task and the main task need to be coupled.
        # Historian.run will launch these two tasks via a TaskGroup.create factory

        parent_task_id = self._get_current_task_id()
        return self._task_manager.start_task(
            parent_task_id,
            func,
            args,
            kwargs,
            task_name=task_name,
            task_factory=self._task_factory_with_historian_context(task_factory),
        )

    def _task_factory_with_historian_context(self, task_factory):
        def create_task(coroutine, name=None):
            ctx = contextvars.copy_context()
            ctx.run(historian_context.set, self)
            ctx.run(current_task_id.set, name)
            return task_factory(
                coroutine,
                name=name,
                context=ctx,
            )

        return create_task

    #
    # Run
    #
    def _wrap_with_args_remembered(self, func, args, kwargs):
        @wraps(func)
        async def wrapped():
            nonlocal args, kwargs
            args = await self.run_step('args', lambda: args)
            kwargs = await self.run_step('kwargs', lambda: kwargs)
            result = await self.run_step(get_function_name(func), func, *args, **kwargs)
            return result

        return wrapped

    def _wrap_with_history_cleanup(self, func):
        # When the workflow is complete, we clean up the remaining records in ledger
        # Most of the records are cleaned up by the step pruning,
        #  but step pruning always leaves behind the closing "step end" record
        #  which we want to delete once the workflow is finished
        #  (so we don't have a memory leak hanging on to obsolete records)

        # So, we clear the history:
        # 1) after the workflow finishes cleanly
        # 2) after the workflow finished with an Exception of any kind
        # 3) EXCEPT a suspending cancellation
        # We can't use a `finally` because there is a condition (suspension)
        #  in which it shouldn't be cleared.

        @wraps(func)
        async def wrapped(*args, **kwargs):
            try:
                result = await func(*args, **kwargs)
                await self._ledger.clear()
                return result

            except asyncio.CancelledError as cancel:
                if not is_suspension(cancel):
                    await self._ledger.clear()
                raise

            except:
                # Any other
                await self._ledger.clear()
                raise

        return wrapped

    def _wrap_with_exception_handling(self, func):
        @wraps(func)
        async def wrapped(*args, **kwargs):
            try:
                result = await func(*args, **kwargs)
                self._resource_manager.signal_workflow_complete()
                self._workflow_complete = True  # TODO - was this necessary?
                return result

            except BaseException as exc:
                if not is_suspension(exc):
                    self._resource_manager.signal_workflow_error(exc)
                    self._workflow_complete = True  # TODO - was this necessary?
                raise

        return wrapped

    async def _run(self):
        quest_logger.debug(f'Running workflow {self.workflow_id}')

        # Wrap func in error handling
        # The order of wrapping is important
        # We want the records for remembering args and running the workflow
        #  to be cleaned up
        # And we want errors in any of these to properly close resource streams
        func = self._wrap_with_args_remembered(self._func, self._args, self._kwargs)
        func = self._wrap_with_history_cleanup(func)
        func = self._wrap_with_exception_handling(func)

        # We use a TaskGroup here to ensure that the external_replay task
        #  exits when the main task fails
        # The external_replay will exit normally when replay is complete

        try:
            async with asyncio.TaskGroup() as _task_factory:
                # noinspection PyTypeChecker
                # The typechecker is confused about the signature of create_task
                # What it expects and what it sees are identical, but it still raises a warning
                self.start_task(
                    self._external_action_handler,
                    (self._external_events,),
                    {},
                    task_name=self.external_task_id,
                    task_factory=_task_factory.create_task
                )

                # noinspection PyTypeChecker
                return await self.start_task(
                    func,
                    (),
                    {},
                    task_name=self.workflow_id,
                    task_factory=_task_factory.create_task
                )

        except ExceptionGroup as eg:
            quest_logger.exception('Task group %s exception', self.workflow_id)
            if len(eg.exceptions) == 1:
                raise eg.exceptions[0]
            else:
                raise

        # Workflow logic completed

    @logged
    def run(self) -> asyncio.Task:
        # We use start_task to make sure this task is also under TaskManager control and will be canceled
        #  correctly when a suspension is signalled
        return self.start_task(self._run, (), {}, task_name=self.workflow_id + '.init',
                               task_factory=asyncio.create_task)

    @logged
    def signal_suspend(self):
        # This function is synchronous because it is called by the SIGINT handler,
        #  which requires a synchronous function

        # The resource streams need to know to stop streaming resources
        self._resource_manager.signal_suspension()

        # This raises a suspension cancellation on ALL tasks
        self._task_manager.signal_suspend()

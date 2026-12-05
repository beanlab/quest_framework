import asyncio
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Protocol, Callable, TypeVar

from .core.history import History
from .core.resources import IDENTITY
from .core.serializer import StepSerializer
from .core.suspension import is_suspension
from .core.workflow import Workflow
from .logs import quest_logger
from .persistence import KeyValueStore


class WorkflowNotFound(Exception):
    pass


class HistoryFactory(Protocol):
    def __call__(self, workflow_id: str) -> History: ...


class WorkflowFactory(Protocol):
    def __call__(self, workflow_type: str) -> Callable: ...


T = TypeVar('T')

workflow_manager = ContextVar('workflow_manager')


class DuplicateAliasException(Exception):
    ...


@dataclass
class _ManagedWorkflow:
    workflow: Workflow
    history: History
    monitor: asyncio.Task | None = None
    cancel_requested: bool = False
    suspend_requested: bool = False
    context_closed: bool = False


class WorkflowManager:
    def __init__(
            self,
            create_workflow: WorkflowFactory,
            create_history: HistoryFactory,
            persistent_kv_store: KeyValueStore,
            serializer: StepSerializer = None
    ):
        self._create_workflow = create_workflow
        self._create_history = create_history
        self._serializer = serializer
        self._workflow_data = persistent_kv_store
        self._entries: dict[str, _ManagedWorkflow] = {}
        # Aliases are runtime routes reconstructed by workflow alias scopes,
        # not independent durable registrations or resource identities.
        self._aliases: dict[str, str] = {}
        self._lock = asyncio.Lock()
        self._closing = False

    async def __aenter__(self):
        for workflow_id, (workflow_type, args, kwargs) in await self._workflow_data.items():
            if workflow_type is None:
                # This workflow was canceled (indicated by None), and thus should not be restarted
                await self._create_history(workflow_id).clear()
                await self._workflow_data.remove(workflow_id)
            else:
                await self._start_workflow(workflow_id, workflow_type, args, kwargs)
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        async with self._lock:
            self._closing = True
            entries = list(self._entries.items())
            for _, entry in entries:
                entry.suspend_requested = True

        # Signal every workflow before waiting for any monitor to terminate.
        errors = []
        for workflow_id, entry in entries:
            try:
                await self._close_workflow(entry, exc_type, exc_val, exc_tb)
            except BaseException as error:
                errors.append(error)

        results = await asyncio.gather(
            *(entry.monitor for _, entry in entries if entry.monitor is not None),
            return_exceptions=True,
        )
        errors.extend(result for result in results if isinstance(result, BaseException))
        if errors:
            raise BaseExceptionGroup('WorkflowManager shutdown errors', errors)

    async def _record_workflow_start(self, workflow_id: str, workflow_type: str, args, kwargs):
        await self._workflow_data.put(workflow_id, (workflow_type, args, kwargs))

    async def _start_workflow(self, workflow_id: str, workflow_type: str, args, kwargs):
        quest_logger.debug('Starting workflow %s %s', workflow_type, workflow_id)
        workflow_manager.set(self)
        history = self._create_history(workflow_id)
        workflow = Workflow(
            workflow_id, self._create_workflow(workflow_type), *args,
            serializer=self._serializer, storage=history, **kwargs
        )
        await workflow.__aenter__()
        entry = _ManagedWorkflow(workflow, history)
        self._entries[workflow_id] = entry
        entry.monitor = asyncio.create_task(
            self._monitor_workflow(workflow_id, entry), name=f'{workflow_id}._monitor'
        )
        entry.monitor.add_done_callback(self._observe_monitor)

    @staticmethod
    def _observe_monitor(task: asyncio.Task):
        if not task.cancelled() and (error := task.exception()) is not None:
            quest_logger.error('Workflow monitor failed', exc_info=(type(error), error, error.__traceback__))

    async def _close_workflow(self, entry: _ManagedWorkflow, exc_type=None, exc_val=None, exc_tb=None):
        # Workflow.__aexit__ signals suspension; it does not wait for execution.
        # Close exactly once: completion, cancellation and shutdown can overlap.
        async with self._lock:
            if not entry.context_closed:
                await entry.workflow.__aexit__(exc_type, exc_val, exc_tb)
                entry.context_closed = True

    async def _cleanup(self, workflow_id: str, entry: _ManagedWorkflow):
        async with self._lock:
            if self._entries.get(workflow_id) is not entry:
                return
            # Keep an ID reserved until both stores are cleaned. A tombstone makes
            # interrupted cleanup finish before startup can resume this workflow.
            await self._workflow_data.put(workflow_id, (None, None, None))
            await entry.history.clear()
            await self._workflow_data.remove(workflow_id)
            self._entries.pop(workflow_id, None)
            for name in tuple(self._aliases):
                if self._aliases[name] == workflow_id:
                    del self._aliases[name]

    async def _monitor_workflow(self, workflow_id: str, entry: _ManagedWorkflow):
        try:
            await entry.workflow.task
        except asyncio.CancelledError as cancel:
            async with self._lock:
                preserve = (entry.suspend_requested or is_suspension(cancel)) and not entry.cancel_requested
            if preserve:
                return
            if not entry.cancel_requested and not is_suspension(cancel):
                # Workflow failures belong to authors; consume and log them.
                quest_logger.exception('Workflow %s failed', workflow_id)
        except BaseException:
            quest_logger.exception('Workflow %s failed', workflow_id)
        await self._close_workflow(entry)
        await self._cleanup(workflow_id, entry)

    async def start_workflow(self, workflow_id: str, workflow_type: str, *args, **kwargs):
        async with self._lock:
            if self._closing:
                raise RuntimeError('WorkflowManager is shutting down')
            if self.has_workflow(workflow_id) or await self._workflow_data.has_key(workflow_id):
                raise ValueError(f'{workflow_id} already in use')
            # Commit registration before execution becomes visible.
            await self._record_workflow_start(workflow_id, workflow_type, args, kwargs)
            await self._start_workflow(workflow_id, workflow_type, args, kwargs)

    async def register_alias(self, alias: str, workflow_id: str):
        """Expose an active workflow under a unique, temporary alternate ID."""
        async with self._lock:
            if self.has_workflow(alias) or await self._workflow_data.has_key(alias):
                raise DuplicateAliasException(f'Alias "{alias}" already exists')
            if workflow_id not in self._entries:
                raise ValueError(f'Unrecognized workflow {workflow_id}')
            self._aliases[alias] = workflow_id

    async def deregister_alias(self, alias: str):
        """Withdraw a runtime alias; repeated withdrawal is harmless."""
        async with self._lock:
            self._aliases.pop(alias, None)

    def invoke_action(self, workflow_id: str, identity: IDENTITY, name: str, *args, **kwargs):
        entry = self._entries.get(self._aliases.get(workflow_id, workflow_id))
        if entry is None:
            raise ValueError(f'Unrecognized workflow {workflow_id}')
        return entry.workflow.invoke_action(identity, name, *args, **kwargs)

    def resource_stream(self, workflow_id: str, identitites: list[str]):
        entry = self._entries.get(self._aliases.get(workflow_id, workflow_id))
        if entry is None:
            raise ValueError(f'Unrecognized workflow {workflow_id}')
        return entry.workflow.resource_stream(identitites)

    def has_workflow(self, workflow_id: str):
        return self._aliases.get(workflow_id, workflow_id) in self._entries

    async def cancel_workflow(self, workflow_id: str):
        async with self._lock:
            workflow_id = self._aliases.get(workflow_id, workflow_id)
            entry = self._entries.get(workflow_id)
            if entry is None:
                if not await self._workflow_data.has_key(workflow_id):
                    raise ValueError(f'Unrecognized workflow {workflow_id}')
                raise ValueError(f'Workflow {workflow_id} has no running instance')
            # Persist cancellation before suspension can let user code resume.
            await self._workflow_data.put(workflow_id, (None, None, None))
            entry.cancel_requested = True

        await self._close_workflow(entry)
        if entry.monitor is not None:
            await asyncio.shield(entry.monitor)


def find_workflow_manager() -> WorkflowManager:
    if (manager := workflow_manager.get()) is not None:
        return manager

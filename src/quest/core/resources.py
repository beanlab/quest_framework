import asyncio
from dataclasses import dataclass
from typing import Any, Callable, AsyncGenerator

from .ledger import Ledger
from .record_types import (
    ACTION_ADD,
    ACTION_INVOKE,
    ACTION_INVOKE_EXTERNAL,
    ACTION_REMOVE,
    STATE_GET,
    STATE_REMOVE,
    STATE_SET,
)
from .replay_stream import ReplayStream
from .suspension import raise_suspension
from .unique_ids import UniqueIdHandler
from .utils import get_function_name
from ..logs import quest_logger

# Two kinds of actions:
# 1) Ledger-monitored action on state. For when multiple tasks touch the same state.
# 2) Externally-visible actions. A subset of (1). Displayed in get_resources().

# Why not have state be handled by synchronous getters?
# Because we won't know when the state has changed in order to publish another get_resources().
# We need to store the values ourselves so we can monitor their change.


IDENTITY = str | None
NAME = str


@dataclass
class Action:
    resource_id: str
    func: Callable
    external: bool


@dataclass
class State:
    resource_id: str
    value: Any
    external: bool


@dataclass
class Resources:
    state: list[tuple[IDENTITY, NAME, Any]]
    actions: list[tuple[IDENTITY, NAME]]


class UnrecognizedIdentity(Exception):
    pass


class ActionNotDefined(Exception):
    pass


class ResourceStream:
    def __init__(self, resource_iterator: AsyncGenerator[Resources, None]):
        self._entered = False
        self._resource_iterator = resource_iterator

    async def __aenter__(self):
        self._entered = True
        return self._resource_iterator

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        self._entered = False
        await self._resource_iterator.aclose()

    def __aiter__(self):
        if not self._entered:
            raise Exception('Must use ResourceStream in `async with`')  # TODO - custom exception or better alternate?
        return self._resource_iterator.__aiter__()


class ResourceManager:
    # TODO - when state is changed, publish resource updates!

    def __init__(self, ledger: Ledger, replay_stream: ReplayStream, unique_ids: UniqueIdHandler):
        self._state: dict[IDENTITY, dict[NAME, State]] = {}
        self._actions: dict[IDENTITY, dict[NAME, Action]] = {}

        self._ledger = ledger
        self._replay_stream = replay_stream
        self._unique_ids = unique_ids

        self._resource_streams_events: dict[IDENTITY, set[asyncio.Event]] = {}
        self._fatal_exception = asyncio.Future()
        self._workflow_suspended = False
        self._workflow_complete = False  # TODO - wire this to historian

    #
    # Workflow lifecycle
    #
    def signal_suspension(self):
        # When the workflow suspends, we need to signal suspension on all resource streams
        self._workflow_suspended = True
        self._trigger_last_round_of_resources()

    def signal_workflow_complete(self):
        self._workflow_complete = True
        self._fatal_exception.set_result(None)
        self._trigger_last_round_of_resources()

    def signal_workflow_error(self, exc):
        self._workflow_complete = True
        self._fatal_exception.set_exception(exc)
        self._trigger_last_round_of_resources()

    def _trigger_last_round_of_resources(self):
        for events in self._resource_streams_events.values():
            for event in events:
                event.set()

    #
    # Resource streaming
    #
    def resource_stream(self, identities: list[IDENTITY]) -> ResourceStream:
        return ResourceStream(self._resource_stream(identities))

    async def _resource_stream(self, identities: list[IDENTITY]) -> AsyncGenerator[Resources, None]:
        # Whenever a resource is changed for an identity,
        #  all events listening to that identity are set.
        # Whenever resources for any identity listened to here are changed,
        #  we issue an updated snapshot of all the resources visible to this stream
        quest_logger.debug('Resource stream started for %s', identities)

        resources_updated = asyncio.Event()

        for ident in identities:
            if ident not in self._resource_streams_events:
                self._resource_streams_events[ident] = set()
            self._resource_streams_events[ident].add(resources_updated)

            # The very first time, we set immediately so the listener gets the current version of the resources
            # From then one we only get an update when something changes
            resources_updated.set()

        try:
            while True:
                quest_logger.debug('Waiting for resources updates to %s', identities)
                await resources_updated.wait()
                resources_updated.clear()
                quest_logger.debug('Resource update observed for %s', identities)

                # When the workflow fails, it fails this future with the exception
                # By waiting on this failed future, the exception propagates to resource observers
                if self._fatal_exception.done():
                    await self._fatal_exception

                if self._workflow_complete:
                    return

                if self._workflow_suspended:
                    raise_suspension()

                yield await self._get_resources(identities)

        finally:
            # `yield` will raise GeneratorExit when .aclose() is called on it.
            # This happens if the consumer of the stream exits the `async for` loop early
            #  (this isn't a feature of for loops-it's a feature of the ResourceStream context).
            # When the loop ends (through GeneratorExit or normally)
            #  we clean up the listeners
            quest_logger.debug('Clean up resource listeners: %s %s', self._resource_streams_events, identities)
            for ident in identities:
                self._resource_streams_events[ident].remove(resources_updated)
                if not self._resource_streams_events[ident]:
                    del self._resource_streams_events[ident]

    async def _get_resources(self, identities: list[IDENTITY]) -> Resources:
        """Return a snapshot of external state and actions"""

        # Wait until the replay is complete before returning resources
        # We rely on the replay to build up the resource state,
        #  so calling this before replay is complete will produce incorrect results
        await self._replay_stream.replay_complete()

        state = [
            (ident, name, state.value)
            for ident in identities
            for name, state, in self._state.get(ident, {}).items()
            if state.external
        ]

        actions = [
            (ident, name)
            for ident in identities
            for name, action in self._actions.get(ident, {}).items()
            if action.external
        ]

        return Resources(state, actions)

    #
    # State and Actions
    #
    def _notify_resource_change(self, identity: IDENTITY):
        quest_logger.debug('Resource change notified for %s', identity)
        for event in self._resource_streams_events.get(identity, []):
            event.set()

    def _create_resource_id(self, task_id, identity, name):
        resource_name = f'{name}|{identity}' if identity is not None else name
        return self._unique_ids.get_unique_id(task_id, resource_name)

    async def _with_single_record(self, record_type, task_id, resource_id, value):
        if (next_record := await self._replay_stream.get_next_record(task_id)) is None:
            await self._ledger.add_record(
                task_id,
                record_type,
                resource_id,
                value
            )
        else:
            with next_record as record:
                assert record['entry_type'] == record_type, str(record)

    async def set_state(self, task_id, identity: str, name: str, value, external: bool):
        if identity not in self._state:
            self._state[identity] = {}

        if state := self._state[identity].get(name):
            resource_id = state.resource_id
        else:
            resource_id = self._create_resource_id(task_id, identity, name)

        await self._with_single_record(STATE_SET, task_id, resource_id, value)

        self._state[identity][name] = State(resource_id, value, external)
        self._notify_resource_change(identity)

    async def get_state(self, task_id, identity, name):
        state = self._state[identity][name]

        await self._with_single_record(STATE_GET, task_id, state.resource_id, None)

        return state.value

    async def delete_state(self, task_id, identity: str, name: str):
        state = self._state[identity][name]
        await self._with_single_record(STATE_REMOVE, task_id, state.resource_id, None)
        del self._state[identity][name]
        if not self._state[identity]:
            del self._state[identity]
        self._notify_resource_change(identity)

    async def add_action(self, task_id, identity: str, name: str, func: Callable, external: bool):
        # TODO - raise if action already exists? Treat state differently (state currently overrides)
        # Maybe we need to have add_state, set_state separately...?

        resource_id = self._create_resource_id(task_id, identity, name)
        await self._with_single_record(ACTION_ADD, task_id, resource_id, get_function_name(func))

        if identity not in self._actions:
            self._actions[identity] = {}

        self._actions[identity][name] = Action(resource_id, func, external)
        if external:
            self._notify_resource_change(identity)

    async def remove_action(self, task_id, identity: str, name: str):
        action = self._actions[identity][name]
        await self._with_single_record(ACTION_REMOVE, task_id, action.resource_id, None)

        del self._actions[identity][name]
        if not self._actions[identity]:
            del self._actions[identity]

        if action.external:
            self._notify_resource_change(identity)

    def has_action(self, identity: IDENTITY, name: str, external: bool):
        action = self._actions.get(identity, {}).get(name, None)
        if external:
            # If we are querying about an external action, the recorded action must be annotated as external
            return action is not None and action.external
        else:
            # Internal calls can also invoke external actions
            return action is not None

    async def invoke_action(self, caller_task_id, identity: IDENTITY, name: str, *args, **kwargs):
        action = self._actions[identity][name]
        await self._with_single_record(ACTION_INVOKE, caller_task_id, action.resource_id, (args, kwargs))
        return await action.func(*args, **kwargs)

    async def invoke_external_action(self, caller_task_id, identity: str, name: str, *args, **kwargs):
        action = self._actions[identity][name]
        await self._with_single_record(
            ACTION_INVOKE_EXTERNAL, caller_task_id, action.resource_id, (identity, name, args, kwargs)
        )
        return await action.func(*args, **kwargs)

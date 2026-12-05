import asyncio
from functools import wraps, WRAPPER_ASSIGNMENTS
from typing import Self

from .resources import IDENTITY
from .historian import Historian


class Workflow:
    # This class embodies the public interface of Historian

    @wraps(Historian.__init__)
    def __init__(self, *args, **kwargs):
        self._args = args
        self._kwargs = kwargs

    async def __aenter__(self) -> Self:
        self._historian = Historian(*self._args, **self._kwargs)
        await self._historian.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self._historian.__aexit__(exc_type, exc_val, exc_tb)

    def __await__(self):
        return self._historian.__await__()

    @property
    def task(self) -> asyncio.Task:
        async def wait_on_historian():
            return await self._historian.workflow_task
        return asyncio.create_task(wait_on_historian(), name='wait_on.' + self._historian.workflow_id)

    def resource_stream(self, identities: list[str]):
        return self._historian.get_resource_stream(identities)

    def invoke_action(self, identity: IDENTITY, name: str, *args, **kwargs):
        return self._historian.external_invoke_action(identity, name, *args, **kwargs)

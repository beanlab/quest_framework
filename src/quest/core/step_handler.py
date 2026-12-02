import asyncio
from typing import Callable, TypedDict, Any

from .ledger import Ledger
from .replay_stream import ReplayStream
from .record_types import STEP_END, STEP_START
from .serializer import StepSerializer
from .suspension import is_suspension
from .unique_ids import UniqueIdHandler
from .utils import serialize_exception, deserialize_exception
from ..logs import quest_logger


class StepResult(TypedDict):
    result: Any | None
    exception: Any | None


class StepHandler:
    def __init__(self,
                 ledger: Ledger,
                 unique_id_handler: UniqueIdHandler,
                 replay_stream: ReplayStream,
                 serializer: StepSerializer
                 ):
        self._ledger = ledger
        self._unique_id_handler = unique_id_handler
        self._replay_stream = replay_stream
        self._serializer = serializer

    async def run_step(self, task_id, func_name, func: Callable, *args, **kwargs):
        step_id = self._unique_id_handler.get_unique_id(task_id, func_name)
        return await self._run_step_with_record_check(task_id, step_id, func_name, func, *args, **kwargs)

    async def _run_step_with_record_check(self, task_id, step_id, func_name, func: Callable, *args, **kwargs):

        if (next_record := await self._replay_stream.get_next_record(task_id)) is None:
            # The replay has finished and we are now running live code
            quest_logger.debug(f'Starting step {func_name} with {args} and {kwargs}')
            await self._ledger.add_record(
                task_id=task_id,
                entry_type=STEP_START,
                entry_id=step_id,
                data=None
            )

        else:
            with next_record as record:
                quest_logger.debug(f'Skipping step {func_name}: {step_id}')

                assert record['entry_id'] == step_id, f'{record["entry_id"]} != {step_id}'
                if record['entry_type'] == STEP_END:
                    # When sub-step records are pruned, only the 'end' record remains
                    # So when we replay, if we find an 'end' record at the beginning of the step,
                    #  it means the step has already completed and we should rehydrate the result
                    if record['data']['exception'] is not None:
                        exception_data = record['data']['exception']
                        ex = deserialize_exception(exception_data)
                        raise ex

                    deserialized_result = await self._serializer.deserialize(record['data']['result'])
                    return deserialized_result

                else:
                    assert record['entry_type'] == STEP_START

        return await self._run_step_with_task_prefix(task_id, step_id, func_name, func, *args, **kwargs)

    async def _run_step_with_task_prefix(self, task_id, step_id, func_name, func: Callable, *args, **kwargs):
        # We keep add the unique step ID to the prefix in order to clearly identify
        # all records under the scope of a step
        # This way we can cleanly prune all obsolete records after a step finishes.

        # We use the last token of the step_id because this has been uniquified,
        # while the function name might be repeated
        unique_func_name = step_id.split('.')[-1]

        try:
            self._unique_id_handler.push_prefix(task_id, unique_func_name)
            return await self._run_step_with_recorded_result(task_id, step_id, func_name, func, *args, **kwargs)

        finally:
            self._unique_id_handler.pop_prefix(task_id)

    async def _run_step_with_recorded_result(self, task_id, step_id, func_name, func: Callable, *args, **kwargs):
        try:
            result = func(*args, **kwargs)
            if hasattr(result, '__await__'):
                result = await result
            quest_logger.debug(f'Completing step {func_name} with {result}')

            serialized_result = await self._serializer.serialize(result)

            await self._ledger.add_record(
                task_id=task_id,
                entry_type=STEP_END,
                entry_id=step_id,
                data=StepResult(result=serialized_result, exception=None)
            )

            return result

        except asyncio.CancelledError as cancel:
            if is_suspension(cancel):
                raise
            else:
                quest_logger.debug(f'{step_id} canceled')
                serialized_exception = serialize_exception(cancel)
                await self._ledger.add_record(
                    task_id=task_id,
                    entry_type=STEP_END,
                    entry_id=step_id,
                    data=StepResult(result=None, exception=serialized_exception)
                )
                raise

        except BaseException as ex:
            # TODO: distinguish persistence failures from business exceptions;
            # framework suspension/reload policy is intentionally not defined yet.
            serialized_exception = serialize_exception(ex)
            quest_logger.debug(f'Exception in {step_id}: {serialized_exception}')

            await self._ledger.add_record(
                task_id=task_id,
                entry_type=STEP_END,
                entry_id=step_id,
                data=StepResult(result=None, exception=serialized_exception)
            )
            raise

        except:
            quest_logger.exception('Unhandled error passing through handle_step!')
            raise

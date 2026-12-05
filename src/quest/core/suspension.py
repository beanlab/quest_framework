from asyncio import CancelledError

SUSPENDED = '__QUEST_SUSPENDED__'


def is_suspension(cancel: BaseException) -> bool:
    return (
            isinstance(cancel, CancelledError)
            and cancel.args
            and isinstance(cancel.args[0], tuple)
            and len(cancel.args[0]) > 1
            and cancel.args[0][0] == SUSPENDED
    )


def is_interrupt_suspension(exc: BaseException) -> bool:
    return is_suspension(exc) and isinstance(exc.args[0][1], KeyboardInterrupt)


def suspend_task(task, cause):
    task.cancel((SUSPENDED, cause))


def raise_suspension(cause=None):
    raise CancelledError((SUSPENDED, cause))

class Historian:
    # Historian manages a ledger
    # It runs a single task that waits for action invocations
    # Each action is started on a new task with arg/kwarg remembered
    # Replay simply kicks off these tasks in order.
    # Perhaps: a queue provides action invocation requests; on replay the queue is repopulated with requests;
    #  the external task grabs these replayed requests and runs them; each task starts, but is immediately gated
    #  on the task start records and ultimately replay at the correct times.

    # We need the idea of a core external action: it is run within the same task group as the core historian task.
    # If any of these fail, they are all canceled together. The main workflow function should be core.
    # Could a system include multiple core workflows in the same Historian scope?

    # If the main workflow function is just a special action,
    # should it be treated special besides being the first to be called?
    # What identity should it be registered with?
    # Or should Historian support invoking any provided function? `invoke(func, *args, **kwargs)` simply calls
    #  the provided function within the context of the Historian.
    # External actions (or internal actions) are just looking up a registered function by name and calling `invoke`.

    # Each external action has the workflow ID + function name, uniquified. These are recorded as external events.
    # Right at the start of replay, tasks are started for each external action from these records.
    # These records are ignored when creating the record gates.
    # These tasks are started immediately, but then gate on the start_task record at the beginning of each.

    # We need special handling around the core workflow functions.
    # Errors need to propagate to other core functions.
    #  This involves running in the same task group and in signalling errors to the replay stream.
    # When all core functions are successfully completed, we clean up the ledger.

    # All external actions need arg/kwarg memory before the task is started.
    # OR, we remember the args, kwargs in the external event record.
    # Storing them in the record is more atomic. If a suspension happens before these are stored, we'd have a problem.

    def init(self):
        for event in self._ledger.get_records():  # get 'invoke' records
            self._external_events.put(event)
        create_task(self.event_handler)

    async def event_handler(self):
        async for event in self._external_events:
            self.invoke(*event)

    async def invoke(self, func, *args, **kwargs) -> asyncio.Task:
        # Remember args, kwargs in ledger
        await self._ledger.add_record(
            self._get_current_task_id(),
            'invoke',
            self._unique_ids.get(get_function_name(func)),
            (args, kwargs)
        )
        self._external_events.put((func, args, kwargs))
        # Where does the Task come from?

    async def main(self, func, *args, **kwargs):
        self.schedule_external_event(func, args, kwargs)

    # It may be that we're not far off already.
    # Just make sure that some `run` logic is used in external event handling
    # and that `run` uses external event to call the main function.

    # We need to ensure that __init__ setups up the run to use the replay correctly
    # Maybe this: calling run starts the external thread and posts to the event queue?

    # The difference between the primary entry point and other external events is that
    # The primary entry point is explicitly called on replay (this call is what starts the replay),
    #  whereas other external events need to be kicked off by the historian from records in the ledger.
    # Thus, all primary entry points would need to be invoked together at the beginning, otherwise
    #  the subsequent events would need to be replayed by historian (you can't rely on outside the historian
    #  to replay the other primary events at the right times).
    # If they are all going to be invoked at the same time, then you might as well just have one function,
    #  and it can be designed to do however many parallel tasks as desired.
    # SO, we only need one primary task.

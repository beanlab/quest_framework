# WorkflowManager result-processing tasks lack lifecycle ownership

## Observed behavior

The current combined test run passes 103 tests and fails only the separately tracked MA13 abrupt-recovery case, but emits two warnings:

```text
RuntimeWarning: coroutine 'WorkflowManager._store_result' was never awaited
```

The warnings were attributed to these integration tests in that run:

- `test_conversation_rebuilds_local_history_without_replaying_consumed_input`
- `test_external_id_alias_routes_filtered_queue_across_restart_and_withdraws`

Warning attribution can reflect garbage-collection timing rather than the coroutine's creation site. The exact scheduling/teardown sequence has not yet been traced.

Reproduce with the explicit current suites, without discovering the old v3 suite:

```bash
poetry run pytest -q -o log_cli=false quest_test/test_action.py quest_test/test_alias.py quest_test/test_identity_queue.py quest_test/test_integration.py quest_test/test_manager.py quest_test/test_persistence.py quest_test/test_process_recovery.py quest_test/test_queue.py quest_test/test_resource.py quest_test/test_state.py quest_test/test_step.py quest_test/test_storage.py quest_test/test_task.py quest_test/test_these.py quest_test/test_time.py quest_test/test_workflow.py
```

## Current implementation

In `src/quest/manager.py`:

- `_start_workflow` attaches a done callback to the public workflow task handle.
- The callback calls `_schedule_store_result`, which creates an `_store_result(...)` coroutine and passes it to `asyncio.create_task`.
- The resulting task is not retained or explicitly awaited by the manager.
- `_schedule_store_result` catches `RuntimeError` from scheduling and silently returns. If scheduling fails after the coroutine has been created, that coroutine is left neither scheduled nor awaited.
- `_store_result` collects and serializes the workflow outcome, updates retained results according to policy, and removes active workflow registration. Suspending cancellation is treated separately.
- `__aexit__` suspends workflows, writes the manager registry and retained-results blobs, and clears running workflows without explicitly joining pending result-processing tasks or their scheduling callbacks.

## Diagnosis boundaries

The warning confirms that an `_store_result` coroutine was created without ultimately being awaited or executed by a task. The swallowed scheduling-error path is a plausible cause, especially around shutdown, but has not been independently reproduced as the precise warning source.

Separately, the absence of explicit ownership/joining of result-processing tasks is visible in the implementation. It raises a potential ordering issue: manager state could be persisted before pending outcome processing finishes. No specific lost-result or stale-registration sequence has yet been established by these warnings alone.

## Desired behavior

- Give the manager explicit ownership of result-processing tasks and account for callbacks that have not yet scheduled their work.
- Establish and document what returning from manager exit guarantees about workflow suspension, terminal outcome processing, and persisted manager state.
- Complete the required outcome processing before saving the corresponding terminal manager state, according to the agreed shutdown contract.
- Observe task failures and handle scheduling failure deliberately; do not silently abandon an outcome-processing coroutine.
- Preserve the distinction between suspension and terminal success/failure, including retention and deletion policies.
- Do not fix this merely by suppressing runtime warnings or closing an unscheduled coroutine while leaving required result handling unperformed.

## Investigation and testing

Use public `quest` APIs and real async execution. Keep lifecycle coordination explicit and bounded, without sleeps, private-field assertions, or mocks of result processing.

1. Trace coroutine creation, scheduling, callback execution, cancellation, and manager exit to identify the warning's exact cause. Allocation tracing can help separate creation from garbage-collection attribution.
2. Cover successful and failed workflows completing near manager exit, with retained and delete-on-finish outcomes, once the exit guarantees are agreed.
3. Check that suspension does not accidentally become a retained terminal cancellation or delete unfinished workflow registration.
4. Reopen a manager over shared `InMemoryBlobStorage` to verify the agreed same-process shutdown outcome. Use filesystem storage and separate processes only when deliberately testing interprocess persistence.
5. Verify both absence of unawaited-coroutine/unobserved-task diagnostics and correctness of retained outcomes/registration; absence of a warning alone is insufficient.

## Related work

- [Revisit persistence for WorkflowManager and Historian](revisit-persistence.md): result-task completion and state-write ordering must fit the broader persistence/terminal-handoff model. This note does not select that model or promise new crash guarantees.
- [Unobserved resource-stream exception Future](resource-stream-unobserved-exceptions.md): a distinct exception-carrier ownership issue, not the same coroutine warning.

No implementation change is included in this note.

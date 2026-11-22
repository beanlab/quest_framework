# Revisit persistence for WorkflowManager and Historian

## Goal

Reconsider the persistence model used by both `WorkflowManager` and `Historian`, including how workflow registration, execution history, terminal outcomes, and deletion remain consistent across interruption. Treat this as a design review, not a request to patch only the manager's missing write or a decision to adopt a particular backend.

## Observed abrupt-recovery gap

`quest_test/test_manager.py::test_manager_discovers_unfinished_workflow_after_abrupt_process_exit` exercises this sequence through the public API:

1. A child process starts a manager and a workflow using real `LocalFileSystemBlobStorage` and `PersistentHistory`.
2. A recorded step writes an external execution witness and returns.
3. The workflow exposes an input queue and signals `READY` after that completed step.
4. The host kills and reaps the child without normal manager/context exit.
5. A fresh process opens the same manager namespace and storage, expecting to discover the unfinished workflow and expose its input action without repeating the completed step.

The fresh manager cannot route the workflow's resource stream: lookup raises `KeyError('durable')`. The test checks observable resumed behavior, not the unresolved presence/metrics semantics of `has_workflow`.

The completed-step history is stored, but the manager does not have the persisted registration needed to discover and replay it. Graceful manager restart passes; it does not establish abrupt-restart durability.

Reproduction:

```bash
poetry run pytest -q quest_test/test_manager.py::test_manager_discovers_unfinished_workflow_after_abrupt_process_exit
```

This is ordinary process-interruption coverage. It does not simulate power loss or interruption inside a filesystem write.

## Current persistence arrangement

Relevant implementation locations:

- `src/quest/manager.py`: `start_workflow` / `_start_workflow` update the in-memory registry. `__aenter__` discovers workflows from the persisted manager registry; it does not discover arbitrary history namespaces. The registry and retained-results blobs are written in `__aexit__`, after suspension of running workflows.
- `src/quest/manager.py`: `_store_result` updates retained outcomes and removes active registration in memory. Those changes also depend on the later manager-exit writes for persistence.
- `src/quest/core/historian.py`: execution is recorded through the ledger/history layer. `_wrap_with_history_cleanup` clears history after successful or exceptional completion, except suspending cancellation.
- `src/quest/persistence.py`: `PersistentHistory.append` writes an event blob and then rewrites its key index. Removal deletes the event and updates the index; clearing deletes events and the index. `LocalFileSystemBlobStorage` writes JSON directly to individual files.

These are separate state transitions and separate writes, not one coordinated durable commit. The manager-registration gap above is reproduced. Other possible interruption windows described below need explicit contracts and verification; they are not all established failures.

## Questions for the redesign

- **Durable acceptance:** When does starting a workflow promise that a new manager can discover it after abrupt interruption? How do registration and the first execution records become durable together, or recover consistently if only one is stored?
- **Source of truth:** What persisted information determines whether a workflow is running, unfinished, completed, failed, or deleted? How should manager metadata and historian history reference each other?
- **Terminal handoff:** How does final history cleanup coordinate with retaining the result/exception and removing active registration? Avoid a window where history is cleared but the terminal outcome is not durable, or a stale registration can restart completed work.
- **History updates:** What consistency is required when interruption occurs between event and index writes, during pruning/removal, or during clearing? What should happen to orphaned events or missing indexed entries?
- **Deletion and shutdown:** When do completion-policy deletion and explicit deletion become durable? What must normal manager exit await, including pending outcome-storage tasks?
- **Storage guarantees:** Define supported process-crash boundaries separately from atomic file replacement, filesystem flushing/power-loss durability, corruption handling, and concurrent writers. Do not silently promise all of them.
- **Simplicity:** Can a single authoritative record/log or a transactional store reduce coordination between manager metadata and execution history? Compare alternatives only against the guarantees actually required; no backend or design is selected here.

The redesign must retain faithful replay and the documented best-effort boundary for external effects. Stronger persistence consistency alone does not make arbitrary external effects exactly once.

## Verification after a persistence decision

Use public `quest` imports, real storage, and separate processes. Keep lifecycle logic visible in tests and use bounded IPC and cleanup rather than sleeps or internal-record assertions.

- Keep the existing abrupt-start/discovery test: completed-step witness, kill without context exit, fresh-process discovery, no repeat of the completed effect, and successful continuation.
- Retain graceful restart and fresh-process retained-success/retained-exception retrieval coverage. Those currently pass after normal manager exit; they are distinct from abrupt recovery.
- Add abrupt interruption after an externally witnessed terminal outcome once its durable acknowledgment boundary is specified; verify the promised retained outcome or deletion behavior after restart.
- Exercise agreed registration, terminal-handoff, deletion, and event/index interruption boundaries. Internal write-boundary fault injection needs an explicitly chosen technique, not assumptions based on an application-level gate.
- Preserve namespace isolation and current replay behavior. Keep any new failure visible rather than weakening durability assertions to match shutdown-only persistence.

## Scope and status

Captured for a persistence-model reconsideration spanning both manager and historian. No persistence fix is included in this item. The separate manager action-routing issue and resource-stream exception diagnostics are outside this item's scope.

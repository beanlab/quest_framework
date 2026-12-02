# Quest persistence refactor: plan and session handoff

## 1. Purpose and status

Refactor ledger persistence and WorkflowManager persistence so Quest supports memory, JSON/filesystem, SQLite, and PostgreSQL without introducing SQL-specific logic into execution core. Preserve faithful replay, record-before-act, and best-effort external-effect semantics.

**Current milestone:** the targeted History refactor is implemented. SQL history now uses individual rows. Step pruning now runs on history load rather than at step completion, with regression coverage for repeated reopening and interleaved sibling-task work. The manager still uses the deprecated blob prototype and its old lifecycle. Root-outcome retention and the proposed manager APIs are not implemented.

This plan consolidates the author interview and subsequent decisions, including decisions that superseded early suggestions. It is a handoff and implementation roadmap, **not authorization to implement every phase without further discussion**. Work with the author on one bounded slice at a time.

### Reading order

1. This document: current decisions, implementation, remaining work and checkpoints.
2. [quest-design.md](quest-design.md): original purpose, replay contracts and responsibility boundaries. Some current limitations described there are targets of this plan, not permanent restrictions.
3. [quest-test-plan.md](quest-test-plan.md): scenario inventory, latest verification, existing failures and test practices.
4. [working-with-quest.md](working-with-quest.md): reconstruction, task ordering, resource lifetimes and test-host coordination.
5. Relevant current source and tests listed below.

There is a separate, broader [core refactor](core-refactor.md), with background in [external-events-refactor.md](external-events-refactor.md). It changes the conceptual relationship between actions, tasks, steps and workflow start. **Coordinate root-outcome/lifecycle work with the author before choosing an execution boundary that conflicts with that direction.** The completed History integration does not implement that broader redesign.

Scratch reports contain supporting evidence but are not required session context. Prefer this document and current source over older scratch proposals.

## 2. Working rules for the next agent

- Inspect the current working tree. It contains intentional user and agent changes; do not revert, overwrite, or commit unrelated work.
- Ask one question at a time when requirements or implementation scope are unclear. Present reasonable alternatives and a recommendation; do not silently resolve lifecycle policy questions.
- Use `--interactive true` for **all delegates**, including investigation and review; the author reports a non-interactive-mode bug. Honor any other author-requested settings for each invocation.
- Keep scope targeted. Do not fix unrelated framework defects or change behavior assertions merely to make a persistence refactor pass.
- Put probes, logs and experiments under `.agents/scratch/`; maintain durable decisions and handoffs under `.agents/remember/`.
- Do not inspect/run v3 tests. The v3 code/tests were consolidated under `v3/` in commit `fb16d0f` (`consolidate v3 code`): source is now under `v3/v3/`, tests under `v3/tests/v3/`. Earlier inspection of persistence/history source (formerly `src/v3/persistence.py` / `src/v3/history.py`) was authorized as a persistence reference, not general v3 exploration. Their blob/index design does not satisfy the new requirements unchanged.

## 3. Settled architecture and requirements

### 3.1 Separate execution, history and manager storage

- Standalone Workflow depends only on `History`, not a manager, SQL engine or database session.
- `History` models one ordered execution ledger. It does not coordinate manager registration or interpret workflow business lifecycle.
- WorkflowManager has different persistence needs and should depend on a separate, backend-neutral manager-storage interface.
- Keep memory and JSON/filesystem options. Add corresponding manager-storage implementations rather than forcing every mode through SQLite.
- SQL implementations of History and manager storage can share an application-provided SQLAlchemy `AsyncEngine`. Workflow still receives a History; the manager receives a manager store, not SQLAlchemy directly.
- This latest separation supersedes the early preference for requiring one combined persistence provider. A convenience factory may wire compatible stores together, but its API is not settled.
- The backend-neutral interfaces are the escape hatch for application-owned storage implementations. No additional non-SQL database adapters are required now.

### 3.2 Durability and ownership

- **Always record before acting.** In particular, registration must commit before workflow execution begins. Successful start must imply discoverability after abrupt process interruption.
- Completed recorded outcomes replay without repeating their bodies. Incomplete work retries. Ordinary code reconstructs deterministically; this is not instruction-pointer restoration.
- Exactly-once external effects are not promised. An effect can happen before its completion record commits; application idempotency/confirmation remains necessary where stronger guarantees are needed.
- Quest owns its transactions and state independently of application transactions. Applications must not manipulate Quest tables directly as an integration mechanism.
- Initially one manager per namespace; the application guarantees exclusive ownership. No distributed leases, multi-worker claiming or shared-writer protocol is required.
- Same-instance async mutations still require serialization. Namespace ownership does not eliminate concurrency between tasks inside a workflow.
- Do not hold transactions or dedicated connections open while business code waits or executes.

### 3.3 History contract

Current `src/quest/core/history.py` defines:

```python
@dataclass(frozen=True)
class HistoryRecord[T]:
    key: str
    value: T

class History[T](Protocol):
    async def load(self) -> None: ...
    def snapshot(self) -> tuple[HistoryRecord[T], ...]: ...
    async def apply(
        self, *, append: Sequence[T] = (), remove: Collection[str] = ()
    ) -> tuple[HistoryRecord[T], ...]: ...
    async def clear(self) -> None: ...
```

Contract:

- Construction performs no storage I/O. Async load precedes replay; load must not overlap mutation.
- Snapshot is a synchronous loaded view, ordered and stable in membership against later changes. No async iteration or streaming requirement.
- Keys uniquely identify stored records, independently of logical step/task/resource IDs. Core carries wrappers/keys through replay and pruning; application payloads remain values. Storage keys must not enter Workflow/authoring APIs or application arguments/results. No reverse lookup or dict-to-hashable conversion is needed.
- Apply atomically removes specified keys and appends new values. Surviving order and append input order are preserved; missing removal keys are harmless. It returns appended wrappers with assigned keys.
- Apply returns only after commit and cache publication. Failed/uncertain updates must not be treated as a successful boundary; execution must stop and reload before reuse. Full framework enforcement of that policy remains unfinished.
- `clear` remains provisionally. It is not needed by current execution paths: Ledger clears by removing snapshot keys through apply. Reevaluate after manager refactoring, rather than expanding it now.
- Use explicit `ListHistory`, not raw lists. The early raw-list compatibility-adapter proposal was superseded by the implementation instruction to migrate tests to the new class.
- Keep payloads JSON-compatible; existing Quest serializers handle application-owned Python types. Do not add pickle.

### 3.4 Manager membership and future lifecycle

These are agreed semantics, not the current implementation:

- Manager is **not a Workflow** and has no replay history that grows forever. It must forget removed workflows.
- A registration means the workflow is still managed. It may be executing, suspended, completed, or cancelled. The word “active” in the interview means **registered**, not necessarily executing.
- Completion retains the registration and history by default, allowing later join. Startup reopens registered histories; a completed root rehydrates its outcome without rerunning business work.
- `join(workflow_id)` only joins registered workflows. It obtains the outcome through normal Workflow/replay, not a separate ledger-result reader or manager result store.
- Cancelling/timing out a join waiter does not cancel workflow execution.
- `cancel(workflow_id)` means permanent cancellation, including after restart. Persist intent before signalling; await actual task termination and async cleanup. Cooperative asyncio cancellation is assumed, not forcibly killing arbitrary Python code.
- `suspend` means resumable interruption. Suspended work automatically resumes at manager startup. A public manual-suspend API is not settled; the recommendation has been to keep it internal initially.
- Suspension must not append resource-withdrawal cleanup records; retain the committed path for reconstruction.
- Removal is allowed only once execution has finished or been cancelled. It deletes registration **and history**; there is no unregister-but-archive option. Applications own long-term archival.
- Reject reuse of an existing ID, including a completed/cancelled retained workflow. Successful removal frees the ID.
- Preserve namespace isolation. Authentication and entitlement to present identities remain application responsibilities.

### 3.5 Root outcome direction

The author proposed enclosing workflow execution in a root step so a completed history becomes a single retained result/exception record after internal pruning. The owner retains it or removes the workflow and forfeits retrieval.

This replaces the proposed separate manager outcome store/terminal handoff. History must not acquire manager-lifecycle responsibilities to implement it.

The exact root boundary is still a design checkpoint: current argument remembering, top-level tasks, external actions and late completion markers extend beyond the user function's existing step. Root outcome persistence must precede loss of replay evidence; interrupted compaction must reopen coherently. Coordinate with the broader core/action refactor before implementing.

### 3.6 Storage failures

Agreed intended policy, still deferred in code:

- A storage outage raises suspension carrying a framework-error indication, not a recorded business exception or terminal root failure.
- Stop the affected workflow and its managed tasks. Other workflows whose writes succeed may continue; no manager-wide outage broadcast.
- Suspension propagates to join awaiters, who must distinguish it from ordinary failure and permanent cancellation.
- Preserve committed history and resumability. Failed registration must not launch execution.
- Host initiates recovery. No automatic retry/resume loop initially.
- Define cancellation during commit, unknown commit outcome, invalidated caches and safe reload explicitly; do not silently retry collisions or continue with stale state.

### 3.7 SQL, schema and performance

- Async SQLAlchemy Core; SQLite and PostgreSQL are initial targets. SQLAlchemy/drivers remain optional, including for importing core and using memory/filesystem histories.
- SQL constructors accept an AsyncEngine; provide convenience engine construction. The caller owns/disposes the engine.
- Create missing tables automatically. Reject incompatible existing schema without modifying data; no implicit migration. A clean persistence API/data-format break is allowed; old stored-workflow migration is not required.
- Use individual record rows for SQL, not full-history document replacement. Prune-heavy SQLite experiments supported this choice; PostgreSQL performance is not established.
- Commit each required record-before-act boundary. Atomic pruning batches and combined already-known append/remove operations are valid; do not batch across dependent execution boundaries. No application-level independent-write batching initially.
- Build then measure. Aspirational scale: thousands of concurrent workflows with hundreds of steps, not a hard initial throughput SLA.
- Memory and filesystem remain their own implementations. In-memory SQLite is not the required replacement for ListHistory; avoid introducing single-shared-connection transaction interference just to unify storage.

## 4. Implemented milestone: keyed async History

### Core integration

- `core/history.py`: the current protocol and opaque wrappers above.
- `core/ledger.py`: async append; wrapper snapshots; atomic bulk key removal. Ledger completion cleanup still exists.
- `core/replay_stream.py`: replay retains wrappers and gates on storage keys, inspecting logical values for validation.
- `core/step_handler.py`: awaited outcome records; no longer prunes at step completion. Completed step starts/interiors may remain until reopening.
- `core/pruning.py`: startup pruning from a stable loaded snapshot. It finds exact matching start/end boundaries, removes completed step interiors and starts by storage key in one atomic removal, and retains completed-step end records. End-only witnesses are left intact; component-aware ID matching avoids confusing names such as `foo` and `foo_bar`. Interleaved sibling-task records must survive. Outcome append and pruning remain separate durability boundaries; root retention/terminal compaction is not implemented.
- `core/tasks.py` and `core/resources.py`: writes awaited before protected task/resource behavior.
- `core/historian.py`: load, then await startup pruning before constructing replay/event views; wrapper-aware event extraction and recording. Existing completion cleanup/lifecycle is retained: normal completion/non-suspension failure still clears history.
- External invocation remains a synchronous API returning an asyncio Task; its submission coroutine records before action execution, and awaiting it returns the action result, not a nested Task. Merely receiving the Task is not a durable acceptance acknowledgment. Any future two-stage acknowledgment API needs explicit discussion.

### Backends and deprecation

- `ListHistory`: loaded in-memory records, instance mutation lock, copied values/snapshots.
- `FileSystemHistory`: directly subclasses ListHistory, no dependency on deprecated blob classes. One keyed JSON file per namespace, async thread-offloaded I/O, atomic temporary-file replacement with file/directory fsync. Preserve this simple format; do not reintroduce multi-file manifests without need.
- `SQLHistory`: rows keyed by namespace and opaque key, explicit ordinal ordering and JSON payload. Indexed namespace/ordinal ordering; only append new rows/delete requested keys. Large delete sets are chunked inside one transaction. Cache/counter publish after commit. Reload derives the next ordinal from surviving maximum, not row count. Exclusive namespace ownership remains required.
- SQL keeps the existing `quest_histories_v1` name deliberately so old document-format tables are rejected rather than becoming silently invisible behind a new table. No migration was added.
- `BlobStorage`, `PersistentHistory`, `LocalFileSystemBlobStorage`, `InMemoryBlobStorage` are deprecated in docstrings (no runtime warnings), but still work. A private atomic JSON writer is shared by new filesystem history and the legacy adapter. **Remove deprecated APIs after manager migration**, not before.

### Startup-pruning coverage and remaining limits

- `quest_test/test_step.py::test_nested_and_prefix_colliding_steps_replay_across_reopens` covers completed nested work and prefix-colliding sibling names across repeated suspension/reopening, asserting public results and no repeated body effects rather than ledger layout.
- `quest_test/test_task.py::test_pruning_preserves_completed_sibling_task_work_interleaved_in_step` deliberately records completed B work between A's step start/end, then verifies both results replay without repeated bodies.
- `quest_test/test_task.py::test_pruning_preserves_incomplete_sibling_task_and_nested_completed_effect` interleaves B's completed effect and incomplete step inside A's interval; reopening skips A, preserves B's completed effect, and retries B's incomplete step.
- These use real public Workflow/task/step APIs, bounded events/gates and ListHistory. They establish in-memory replay behavior, not process/disk durability.
- The current algorithm can scan quadratically in history size; large-history performance is unmeasured. A dictionary indexing exact step boundaries plus a second component-aware ancestor pass was discussed, but not implemented.
- Resource/event cleanup still contains legacy `delete_resource` / `external` branches, while current producers use other record types. Reconciling resource/event ownership remains a TODO, not a completed guarantee.
- Atomic removal uses History.apply, but dedicated pruning-write failure/uncertain-commit recovery tests have not been added. Do not claim automatic framework-error suspension or safe reuse of uncertain caches.

### Fixed intermittent SQL recovery issue

The intermittent pending-action replay failure is resolved. During suspension, direct `Action.__aexit__` had unconditionally recorded action withdrawal while a new SQLHistory instance reopened the namespace. Old cleanup and new replay raced at the same ordinal. The document backend could hide the same overlapping-writer issue as last-writer-wins data loss.

The fix skips Action withdrawal on Quest suspension, consistent with State/Resource. No settling waits, collision retries, relaxed uniqueness or SQL schema changes were used. The author confirmed the fix from another session. That session reported 20/20 exact SQLite recovery runs and 5/5 focused suite repetitions without background uniqueness errors; these counts predate the subsequent test simplification.

## 5. What is not implemented

- Durable manager registration before execution; MA13 still fails.
- A new manager-storage interface or its memory/filesystem/SQL implementations.
- Retained root outcomes/single-record completion histories.
- The proposed join/cancel/remove lifecycle and removal of separate manager results.
- Framework-error storage suspension, cache invalidation and uncertain-commit recovery policy.
- Full PostgreSQL verification, performance guarantees, distributed ownership or corruption/power-loss recovery guarantees.

Do not infer those capabilities from the successful History tests.

Current manager facts: `manager.py` takes BlobStorage and a separate synchronous HistoryFactory, reloads registry/result blobs on entry, primarily persists manager state on exit, schedules `_store_result` callbacks, and removes registration on completion. These are the old semantics to replace, not the agreed end state.

## 6. Recommended staged work

### Phase A — confirm the next boundary with the author

Discuss one item at a time; do not ask the author to approve a large implementation package.

1. How should root-outcome retention fit the parallel core/action refactor? Decide the minimal execution boundary and sequencing before changing Historian lifecycle.
2. Define the manager-store protocol and how it is paired with each history implementation. Do not force every backend to masquerade as SQL or expose SQL sessions in core.
3. Define durable manager removal/history deletion, including filesystem crash recovery. Sharing an engine alone does not make separate calls one transaction. SQL should use a shared transaction; filesystem needs a recoverable strategy before claiming equivalent behavior. Keep coordination outside History.
4. Settle representation/acknowledgment of permanent cancellation and framework suspension; determine how they survive restart without business execution.

Other queued choices: final API names; whether any auto-removal policy is needed beyond default retention; aliases durability/collision rules; optional schema setup controls; obsolete AWS adapter disposition. Public suspend is not a required initial feature.

### Phase B — retain workflow root outcomes

After resolving Phase A's lifecycle boundary:

- Reuse normal step result/exception recording rather than adding a second result parser.
- Enclose relevant argument/task/resource/external-event records; replacing one `clear` call is not sufficient.
- Preserve incomplete histories on suspension and stop suspension-time writes.
- Commit the terminal outcome before pruning needed evidence; use atomic apply where appropriate. Account for a crash between older separate outcome/pruning boundaries and coherent recovery.
- Reopening completed history must return/raise its retained outcome with no business-body execution and no growing residue of task markers.
- Preserve observer publication/invocation barriers and terminal stream behavior. Declare the durable completion acknowledgment boundary.

Deliver focused public Workflow tests for result/exception replay, nested tasks and steps, external requests, repeated suspension, and terminal compaction/reopen.

### Phase C — manager storage and durable registration

- Introduce the small manager-specific interface based on agreed operations: load registrations, register, persist cancellation intent, remove with associated history cleanup. Method names/schema are not prescribed here.
- Implement memory, filesystem and SQL stores. Reuse safety-critical filesystem helpers, not the deprecated generic blob abstraction. Keep SQL implementations optional and share the application engine with SQLHistory where desired.
- Persist registration before execution and reject duplicates durably; recover original workflow type/arguments on startup. Keep namespace isolation and explicit caller-owned engine lifecycle.
- Keep completed registrations until removal; do not add a separate terminal-result table or unregistered-history lookup API.
- Close MA13 without weakening its abrupt-process assertions. Manager shutdown must not be the only persistence boundary.

### Phase D — join, cancel, remove and shutdown

- Implement join through managed Workflow tasks/replay; shield execution from join-waiter cancellation.
- Durable permanent cancel intent before signal; await task termination and cleanup. A crash after intent must not restart unwanted business execution. Retained cancelled workflows remain joinable as cancelled.
- Remove only after execution ends, deleting both registration and history with agreed crash semantics. Only then permit ID reuse. Do not silently orphan history or archive it inside Quest.
- Replace old `_results`, `_store_result` outcome persistence and obsolete get-result/deletion policy paths as their responsibilities disappear.
- Own/drain background tasks at shutdown; propagate suspension/failure coherently. Do not incidentally change unrelated author-managed task lifetime contracts.

### Phase E — storage failure policy

This can move earlier if required for a safe preceding phase, but needs an explicit decision:

- Classify storage errors outside the business-exception path, including errors during result serialization/commit/pruning as appropriate.
- Suspend only affected execution, carrying the framework reason through awaiters.
- Prevent post-suspension cleanup writes and stale cache use; define commit cancellation/unknown outcome handling.
- Test actual persistence/recovery boundaries, not just Python exceptions injected before I/O. Agree fault-injection techniques before adding low-level write-boundary tests.

### Phase F — remove the prototype and finish validation

- Remove deprecated blob classes and exports only after manager factories, tests, demos and any supported optional adapters no longer use them.
- Decide whether to remove History.clear; current execution does not require it. Do not preserve redundant methods solely for the old prototype.
- Update public examples and factories. Keep implementation-specific imports optional and no hidden SQL requirement for ListHistory/filesystem execution.
- Run SQLite and PostgreSQL coverage; if PostgreSQL is unavailable, report skips instead of claiming support is verified.
- Update this plan, the test plan and relevant backlog items with precise completed/deferred scope.

## 7. Validation and baseline

### Latest observed full run

```sh
poetry run pytest -q -o log_cli=false quest_test/test_*.py
```

The shell selects root-level files only; no v3 discovery. The latest full run, reported by the delegate after adding the concurrent-pruning regressions, had **132 cases: 125 passed, 2 failed, 5 skipped**. Five skips were PostgreSQL (`QUEST_TEST_POSTGRES_URL` absent). This supersedes the earlier 123 passed / 1 failed / 5 skipped observation. No new test run was performed solely to update this document.

Failures:

- `quest_test/test_manager.py::test_manager_discovers_unfinished_workflow_after_abrupt_process_exit`: a completed-step witness exists, but the fresh manager cannot discover registration (`KeyError: 'durable'`). This is the known MA13 gap tracked in [revisit-persistence](../backlog/revisit-persistence.md), not the resolved ordinal race.
- `quest_test/test_integration.py::test_accepted_resource_action_replays_nested_effect_and_publishes_confirmation` (CX04): action replay, completed-effect suppression and confirmation assertions pass, then the test times out awaiting the root workflow result. Its service intentionally waits forever; action completion does not complete that root. A focused investigation reproduced the same timeout on an isolated `fb16d0f` baseline without the pruning changes, so this is not a pruning regression. The test/lifecycle mismatch remains unfixed. A scoped correction would remove the root-result expectation or explicitly let the service finish before awaiting it.

Focused task/step/history validation after adding concurrency coverage: **38 passed, 5 skipped**. The full run and focused counts are separate runs, not cumulative evidence.

Known `Future exception was never retrieved` diagnostics appeared for intentional workflow failures/replay mismatches. Do not call those fixed because assertions pass. Resource-stream exception diagnostics and [manager result-task lifecycle](../backlog/manager-result-task-lifecycle.md) remain separate concerns. The broader stream redesign is documented in [resource-stream-revisit.md](resource-stream-revisit.md); the older unobserved-exception backlog path referenced in previous plans is absent from the current tree. Historical unawaited `_store_result` warnings were not reproduced in that full run; the ownership issue is not claimed resolved.

The repeat-run numbers for the resolved SQL race came from the other session and are separate evidence, not a new full run performed while writing this plan. Reverify after code changes.

### Tests to preserve and extend

- Real public API execution, no mocks of replay/storage machinery. Every test needs a scenario comment and useful phase/coordination comments.
- Existing step/task/resource/action behavior assertions should survive internal changes unless the author explicitly changes the corresponding API semantics.
- History backend tests cover keys/order, atomic mixed apply, bulk pruning, reload after ordinal gaps/full deletion, namespace isolation, concurrency, real workflow replay and pending external requests.
- `test_sql_history.py` intentionally retains one observable atomicity/cache-consistency test with real SQLite insert failure. Do not restore exact index/type assertions or survivor-rewrite tests merely to pin implementation details.
- For new manager semantics cover registration before act, retained completed/cancelled join across restart, duplicate rejection, join waiter cancellation, permanent cancel/cleanup, removal/ID reuse and namespace isolation.
- Use real files/databases and fresh objects/processes where continuity is claimed. ListHistory reuse is ephemeral replay, not durable reload. Keep clocks/gates bounded; no arbitrary sleeps or mandatory suspension-settling waits to mask races.
- Test normal, exceptional, suspended and cancelled paths, including meaningful resource-bearing concurrent cases. Account for accepted external actions and observer timing without demanding every intermediate snapshot.
- Preserve the best-effort external-effect/idempotency tests. Stronger storage consistency does not imply exactly-once external calls.
- Use file-backed SQLite for durability/recovery; in-memory DBs cannot establish it. PostgreSQL tests must not drop shared unrelated schemas/data.

## 8. Source map

| Area | Main locations |
| --- | --- |
| History contract, wrappers | `src/quest/core/history.py` |
| Memory/filesystem, deprecated blob APIs | `src/quest/persistence.py` |
| SQL history, engine helper, schema | `src/quest/extras/sql.py` |
| Current manager and factories | `src/quest/manager.py`, `quest_test/testing_utils.py`, `src/demos/many_workflows.py` |
| Historian setup, root execution, external replay | `src/quest/core/historian.py` |
| Ledger, gates, steps, startup pruning | `core/ledger.py`, `core/replay_stream.py`, `core/step_handler.py`, `core/pruning.py` under `src/quest/` |
| Tasks/resources/suspension | `core/tasks.py`, `core/resources.py`, `core/suspension.py` under `src/quest/` |
| Suspension-aware scope cleanup | `src/quest/authoring/decorators.py` |
| Standalone wrapper / exports | `src/quest/core/workflow.py`, `src/quest/__init__.py` |
| Backend and SQL correctness tests | `quest_test/test_history.py`, `quest_test/test_sql_history.py` |
| Startup pruning and interleaved-task replay tests | `quest_test/test_step.py`, `quest_test/test_task.py` |
| Manager and recovery acceptance | `quest_test/test_manager.py`, `test_persistence.py`, `test_process_recovery.py`, `test_integration.py` under `quest_test/` |

Start by asking the author which bounded next phase they want to work through. Do not reimplement completed History work or begin the whole manager/core redesign solely from this handoff.

# Quest persistence refactor: plan and session handoff

## 1. Purpose and status

Refactor ledger persistence and WorkflowManager persistence so Quest supports memory, JSON/filesystem, SQLite, and PostgreSQL without introducing SQL-specific logic into execution core. Preserve faithful replay, record-before-act, and best-effort external-effect semantics.

**Current milestone:** the targeted History refactor, normal terminal-outcome replay, resource/external pruning, and suspension on append-write failures are implemented. Histories are retained after completion; completed user-function root steps replay their recorded outcome, while ordinary code outside recorded boundaries may reconstruct. Startup pruning removes completed step interiors and obsolete resource/external lifetimes. No automatic completion purge, single-record terminal compaction, or constant record-count target is intended. On an append failure, the affected workflow suspends with the cause carried through task cancellation; the host explicitly reopens it to reload history. This does not convert every direct History operation into suspension or establish a general cache invalidation/unknown-commit protocol. The manager still uses the deprecated blob prototype and its old lifecycle; broader core/action refactoring and manager APIs are not delivered.

This plan consolidates the author interview and subsequent decisions, including decisions that superseded early suggestions. It is a handoff and implementation roadmap, **not authorization to implement every phase without further discussion**. Work with the author on one bounded slice at a time.

### Reading order

1. This document: current decisions, implementation, remaining work and checkpoints.
2. [quest-design.md](quest-design.md): original purpose, replay contracts and responsibility boundaries. Some current limitations described there are targets of this plan, not permanent restrictions.
3. [quest-test-plan.md](quest-test-plan.md): scenario inventory, latest verification, existing failures and test practices.
4. [working-with-quest.md](working-with-quest.md): reconstruction, task ordering, resource lifetimes and test-host coordination.
5. Relevant current source and tests listed below.

There is a separate, broader [core refactor](core-refactor.md), with background in [external-events-refactor.md](external-events-refactor.md). It changes the conceptual relationship between actions, tasks, steps and workflow start. **Coordinate any further execution-boundary/lifecycle changes with the author before choosing an approach that conflicts with that direction.** The completed History and targeted terminal replay work do not implement that broader redesign.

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
- Removal is allowed only once execution has finished or been cancelled. Registration lifecycle/API semantics remain future work. Automatic history purge is not part of completion; the application author owns purge policy through persistence setup. Any manager-removal/history-purge coupling must be revisited rather than assumed, and applications own long-term archival.
- Reject reuse of an existing ID, including a completed/cancelled retained workflow. Successful removal frees the ID.
- Preserve namespace isolation. Authentication and entitlement to present identities remain application responsibilities.

### 3.5 Root outcome and retention

Normal Workflow replay now retrieves the retained outcome of the user-function root step (structured result, `None`, or failure type/arguments) without rerunning its body. Histories remain after completion; startup step pruning continues, but completion does not clear history. Ordinary code outside recorded boundaries may reconstruct on replay.

There is no single-record terminal compaction and no constant-record-count goal. Do not add automatic history purge at completion. The application author owns purge policy through persistence setup. This targeted behavior does not deliver the broader core/action refactor; coordinate future execution-boundary work with that direction.

### 3.6 Storage failures

**Implemented for append writes through `Ledger.add_record`:** it catches `BaseException` from `History.apply(append=...)` and raises framework suspension carrying the original cause. Historian's suspension callbacks cover managed tasks, including external-submission tasks; `signal_suspend` cancels the workflow's tasks, and the `(SUSPENDED, cause)` cancellation payload preserves the cause as cancellation propagates. The focused public-API filesystem test verifies that failure to replace the history file while recording an external action ends/cancels the workflow task. The agreed recovery policy is to preserve committed history and have the host explicitly reopen the affected workflow; re-entry loads history again. There is no automatic retry/resume loop.

**Resolved startup-error policy:** history loading and startup pruning happen before workflow execution starts. Errors propagate to the host and abort opening; there is no running workflow to suspend. Do not catch these errors merely to convert them into suspension or continue into replay. The host may explicitly reopen, which reloads durable history, including when a pruning write may have committed before reporting failure. No dedicated test of this straight-line exception propagation is required; revisit testing if startup gains recovery, background loading, or execution scheduling before loading/pruning completes.

**Coverage boundary / remaining policy:** this is not a universal History-backend error adapter. Direct `History` operations outside `Ledger.add_record` are not converted by this catch; startup load/pruning propagation is intentional, not missing suspension coverage. Do not infer that cache invalidation or a general unknown-commit protocol has been implemented. A possibly committed append is resolved on explicit reopen by loading durable records and replaying; no dedicated unknown-commit/crash fault-injection test currently verifies this. Failed registration semantics remain future manager work.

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
- `core/ledger.py`: async append; wrapper snapshots; atomic bulk key removal. Completion no longer clears retained history.
- `core/replay_stream.py`: replay retains wrappers and gates on storage keys, inspecting logical values for validation.
- `core/step_handler.py`: awaited outcome records; no longer prunes at step completion. Completed step starts/interiors may remain until reopening.
- `core/pruning.py`: startup pruning from a stable loaded snapshot. It finds exact matching start/end boundaries, removes completed step interiors and starts by storage key in one atomic removal, and retains completed-step end records. End-only witnesses are left intact; component-aware ID matching avoids confusing names such as `foo` and `foo_bar`. Interleaved sibling-task records must survive. Outcome append and pruning remain separate durability boundaries; no single-record terminal compaction is intended.
- `core/tasks.py` and `core/resources.py`: writes awaited before protected task/resource behavior.
- `core/historian.py`: load, then await startup pruning before constructing replay/event views; wrapper-aware event extraction and recording. Histories are retained after normal completion and non-suspension failure; no automatic completion purge.
- External invocation remains a synchronous API returning an asyncio Task; its submission coroutine records before action execution, and awaiting it returns the action result, not a nested Task. Merely receiving the Task is not a durable acceptance acknowledgment. Any future two-stage acknowledgment API needs explicit discussion.

### Backends and deprecation

- `ListHistory`: loaded in-memory records, instance mutation lock, copied values/snapshots.
- `FileSystemHistory`: directly subclasses ListHistory, no dependency on deprecated blob classes. One keyed JSON file per namespace, async thread-offloaded I/O, atomic temporary-file replacement with file/directory fsync. Preserve this simple format; do not reintroduce multi-file manifests without need.
- `SQLHistory`: rows keyed by namespace and opaque key, explicit ordinal ordering and JSON payload. Indexed namespace/ordinal ordering; only append new rows/delete requested keys. Large delete sets are chunked inside one transaction. Cache/counter publish after commit. Reload derives the next ordinal from surviving maximum, not row count. Exclusive namespace ownership remains required.
- SQL keeps the existing `quest_histories_v1` name deliberately so old document-format tables are rejected rather than becoming silently invisible behind a new table. No migration was added.
- `BlobStorage`, `PersistentHistory`, `LocalFileSystemBlobStorage`, `InMemoryBlobStorage` are deprecated in docstrings (no runtime warnings), but still work. A private atomic JSON writer is shared by new filesystem history and the legacy adapter. **Remove deprecated APIs after manager migration**, not before.

### Startup-pruning and terminal-replay coverage and remaining limits

- `quest_test/test_pruning.py` covers obsolete descendant resource/external work across nested completed scopes and reused names; continuing-only and empty invocations are preserved; mixed obsolete/continuing invocation dependencies raise `ValueError` before mutation; component-prefix-colliding interleaved external siblings survive. Obsolete lifetimes are unioned before invocation classification; deletion is one atomic apply.
- Resource creation IDs are unique via the shared `UniqueIdHandler`; each resource operation's `entry_id` is the exact creation resource ID, and `task_id` identifies the caller. No new record field or payload envelope was added. Record types are centralized in `core/record_types.py`; state removal is `remove_state`.
- `quest_test/test_terminal_reopen.py` verifies structured success, `None`, and failure type/arguments across ListHistory, filesystem and SQLite; nested task success/failure, repeated opens, and accepted external action replay with nested effect are covered. Optional PostgreSQL coverage skips when not configured.
- Existing step/task regressions cover nested/prefix-colliding scopes, interleaved sibling work, and incomplete sibling retry. The fresh-process terminal outcome case has not been added; backend replay tests are not proof of abrupt-process manager recovery.
- The current algorithm's large-history performance is unmeasured. Append-write failures through `Ledger.add_record` suspend the affected workflow, covered by the focused filesystem replacement-failure test. Startup load/pruning errors intentionally propagate and abort opening before execution starts; they do not need suspension conversion or a dedicated exception-propagation test. Unknown-commit/crash fault injection and a general cache invalidation protocol are not implemented or tested. Async cleanup warnings also remain unresolved; the focused pass does not verify them fixed.

### Fixed intermittent SQL recovery issue

The intermittent pending-action replay failure is resolved. During suspension, direct `Action.__aexit__` had unconditionally recorded action withdrawal while a new SQLHistory instance reopened the namespace. Old cleanup and new replay raced at the same ordinal. The document backend could hide the same overlapping-writer issue as last-writer-wins data loss.

The fix skips Action withdrawal on Quest suspension, consistent with State/Resource. No settling waits, collision retries, relaxed uniqueness or SQL schema changes were used. The author confirmed the fix from another session. That session reported 20/20 exact SQLite recovery runs and 5/5 focused suite repetitions without background uniqueness errors; these counts predate the subsequent test simplification.

## 5. What is not implemented

- Durable manager registration before execution; MA13 still fails.
- A new manager-storage interface or its memory/filesystem/SQL implementations.
- The broader core/action refactor and proposed join/cancel/remove lifecycle; separate manager results remain in the old implementation.
- A universal suspension adapter for History operations outside append writes through `Ledger.add_record`; general cache invalidation and unknown-commit/crash recovery policy. Startup load/pruning errors intentionally propagate before execution and are resolved policy, not outstanding suspension work.
- Resolution of async cleanup warnings; full PostgreSQL verification; fresh-process terminal-outcome coverage; performance guarantees, distributed ownership or corruption/power-loss recovery guarantees.

Normal root-outcome replay and resource/external pruning are implemented as described above; do not list root retention or single-record compaction as outstanding. Do not claim all core issues are addressed.

Do not infer those capabilities from the successful History tests.

Current manager facts: `manager.py` takes BlobStorage and a separate synchronous HistoryFactory, reloads registry/result blobs on entry, primarily persists manager state on exit, schedules `_store_result` callbacks, and removes registration on completion. These are the old semantics to replace, not the agreed end state. The author has assigned history purge policy to the application through persistence setup. How that affects the previously agreed manager removal/history-deletion coupling must be explicitly revisited; this session did not settle a replacement manager-removal API.

## 6. Recommended staged work

### Phase A — confirm the next boundary with the author

Discuss one item at a time; do not ask the author to approve a large implementation package.

1. Define the manager-store protocol and how it is paired with each history implementation. Do not force every backend to masquerade as SQL or expose SQL sessions in core.
2. Revisit manager registration/removal and application-owned history purge policy. Do not assume removal automatically purges history or silently prescribe crash-atomic purge semantics; settle the public API and setup responsibility with the author.
3. Settle representation/acknowledgment of permanent cancellation and restart semantics. Append-write suspension is implemented at `Ledger.add_record`; startup load/pruning errors intentionally propagate and abort opening. Manager-level durable suspension semantics remain future work.
4. Coordinate the broader core/action refactor with any future execution-boundary changes; normal terminal replay is implemented and single-record compaction is not a goal.

Other queued choices: final API names; whether any auto-removal policy is needed beyond default retention; aliases durability/collision rules; optional schema setup controls; obsolete AWS adapter disposition. Public suspend is not a required initial feature.

### Phase B — maintain and extend terminal replay

Normal retained-outcome replay is implemented and covered for structured result, `None`, failure type/arguments, nested tasks, repeated reopening, and accepted external action with nested effects. Do not add single-record terminal compaction or automatic completion purge. If changing the recorded execution boundary as part of the broader core/action refactor, preserve these replay guarantees and explicitly test crash/reopen behavior. Fresh-process terminal-outcome coverage remains unverified.

### Phase C — manager storage and durable registration

- Introduce the small manager-specific interface based on agreed operations: load registrations, register, persist cancellation intent, and remove registrations. Settle any history-cleanup coordination with the author in light of application-owned purge policy. Method names/schema are not prescribed here.
- Implement memory, filesystem and SQL stores. Reuse safety-critical filesystem helpers, not the deprecated generic blob abstraction. Keep SQL implementations optional and share the application engine with SQLHistory where desired.
- Persist registration before execution and reject duplicates durably; recover original workflow type/arguments on startup. Keep namespace isolation and explicit caller-owned engine lifecycle.
- Keep completed registrations until removal; do not add a separate terminal-result table or unregistered-history lookup API.
- Close MA13 without weakening its abrupt-process assertions. Manager shutdown must not be the only persistence boundary.

### Phase D — join, cancel, remove and shutdown

- Implement join through managed Workflow tasks/replay; shield execution from join-waiter cancellation.
- Durable permanent cancel intent before signal; await task termination and cleanup. A crash after intent must not restart unwanted business execution. Retained cancelled workflows remain joinable as cancelled.
- Settle registration removal, ID reuse, and application-owned history purge setup with the author. Do not assume completion purges history, couple manager removal to implicit history deletion, or add an archive policy inside Quest.
- Replace old `_results`, `_store_result` outcome persistence and obsolete get-result/deletion policy paths as their responsibilities disappear.
- Own/drain background tasks at shutdown; propagate suspension/failure coherently. Do not incidentally change unrelated author-managed task lifetime contracts.

### Phase E — storage failure policy

Append-write failure suspension is already implemented through `Ledger.add_record`; keep future work bounded and agree any expanded scope explicitly:

- Startup load/pruning failure policy is resolved: propagate errors to the host and abort opening before execution starts. No suspension conversion or dedicated straight-line exception-propagation test is needed; revisit if startup ordering or error handling changes. Classify any other direct-History failures only as needed.
- Preserve the existing behavior of suspending only the affected workflow and carrying the cause through task cancellation. Manager-level durable suspension semantics are not delivered.
- Define any broader stale-cache and cancellation/unknown-commit policy only if required. Explicit host reopen reloads durable history; there is no retry loop or storage redesign requirement.
- The public-API filesystem test injects an `os.replace` failure on the append path. It does not cover unknown-commit/crash fault injection; agree any further low-level tests before adding them.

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

The shell selects root-level files only; no v3 discovery. The latest full run reported **152 cases: 142 passed, 2 failed, 8 skipped, 1 warning**. PostgreSQL was among the optional skipped coverage; `QUEST_TEST_POSTGRES_URL` was not configured. No fresh-process terminal-outcome test was run. No new test run was performed solely to update this document.

Failures from that historical run (CX04 has since been resolved; MA13 remains outstanding):

- `quest_test/test_manager.py::test_manager_discovers_unfinished_workflow_after_abrupt_process_exit`: a completed-step witness exists, but the fresh manager cannot discover registration (`KeyError: 'durable'`). This is the known MA13 gap tracked in [revisit-persistence](../backlog/revisit-persistence.md), not the resolved ordinal race.

**CX04 — resolved, not outstanding:** `quest_test/test_integration.py::test_accepted_resource_action_replays_nested_effect_and_publishes_confirmation` now uses standalone public `Workflow` with retained `PersistentHistory`; it does not await the intentionally non-terminating root service. It verifies recovery of an accepted action, suppression of a completed nested effect, and publication of confirmation after reopening. Focused test: **1 passed in 0.09s**. The full integration module: **4 passed in 0.13s**. Both runs emitted the known `Historian._run` `coroutine ignored GeneratorExit`/pending-task cleanup warning; this remains unresolved. These are new focused results, not a rerun of the historical full suite.

Focused pruning/step/task validation plus the targeted terminal external-action replay: **24 passed, 1 warning**. The full and focused counts are separate runs, not cumulative evidence.

The full run emitted a `PytestUnraisableExceptionWarning` from a `Historian._run` coroutine (`RuntimeError: coroutine ignored GeneratorExit`) during resource cleanup. The earlier focused run also emitted an unraisable coroutine cleanup warning. Async cleanup warnings remain unresolved; do not treat passing assertions as fixing them. Resource-stream and manager result-task lifecycle concerns remain separate.

### Subsequent focused persistence-error verification

After the historical full run above, the main agent reported:

```sh
poetry run pytest -q -o log_cli=false quest_test/test_persistence.py
```

Result: **5 passed in 0.30s**, including `test_filesystem_write_failure_suspends_workflow`. This focused public-API test permits a low-level `os.replace` fault injection, verifies the filesystem append-write failure is exercised, and observes that the workflow task finishes as cancelled. It does not retain a separate managed-child cleanup witness or cover unknown-commit/crash behavior. Startup load/pruning errors intentionally propagate before execution; a dedicated test of that straight-line propagation is not required. This is additive focused evidence, not a new full-suite run; the historical full-run counts and failures above remain the last full baseline. This focused pass does not establish that the earlier cleanup warnings are fixed.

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
| Startup pruning and interleaved-task replay tests | `quest_test/test_pruning.py`, `quest_test/test_step.py`, `quest_test/test_task.py` |
| Retained terminal outcome replay | `quest_test/test_terminal_reopen.py` |
| Manager and recovery acceptance | `quest_test/test_manager.py`, `test_persistence.py`, `test_process_recovery.py`, `test_integration.py` under `quest_test/` |

Start by asking the author which bounded next phase they want to work through. Do not reimplement completed History work or begin the whole manager/core redesign solely from this handoff.

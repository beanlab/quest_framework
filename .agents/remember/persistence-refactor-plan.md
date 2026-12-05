# Quest persistence refactor: plan and session handoff

## Latest update: KV implementations, test migration, and aliases

This update supersedes older statements below that the KV protocol/backends and
root-level test migration are wholly unfinished. Other deferred work remains.

- `persistence.py` now defines the async `KeyValueStore` protocol with string
  keys, JSON-compatible values, committed `put`/`remove`, async `has_key`, and
  detached `items` snapshots. `InMemoryKeyValueStore` and
  `FileSystemKeyValueStore(root_folder)` are implemented and publicly exported.
  Filesystem KV uses one atomically replaced JSON file per opaque key; store
  directories must be distinct from history directories.
- `quest.extras.sql.SQLKeyValueStore(namespace, engine)` is now implemented
  alongside SQLHistory. It uses one JSON row per namespace/key, lazy compatible
  schema setup, short transactions, and instance-serialized operations. Put
  atomically deletes/reinserts a single key; reads query SQL directly, with no
  explicit load or cache. SQL dependencies remain optional, and both interfaces
  can share the caller-owned engine. History table creation is scoped to its own
  table so it does not implicitly create or modify KV storage.
- Targeted SQL KV tests cover fresh-engine durability, detached JSON/null values,
  namespace isolation, per-instance concurrency, concurrent SQLite namespace
  initialization, rollback after a failed replacement, schema rejection without
  modification, and real manager suspension/reopen followed by terminal cleanup
  of both SQL registration and history. The manager test uses fresh store/history
  objects sharing an engine; it is not an abrupt-process SQL recovery test.
- The author removed legacy blob/PersistentHistory implementations; their stale
  public exports and active root-level test references have now been removed.
  Demos and optional adapters have not been migrated by this test-refresh task.
- General tests now use official in-memory persistence. Filesystem and SQLite
  have targeted backend-specific tests, including durable workflow replay. Broad
  backend multiplication of general history/terminal tests was removed at the
  author's request. PostgreSQL was not exercised by the refreshed suite.
- Manager tests use the current constructor, ID-first start arguments, automatic
  success/failure cleanup, and cancellation; manager result-retention and separate
  delete API tests are removed. Host coordination replaces manager result lookup.
  Narrow coordination/fault adapters wrap real persistence/execution where needed.
- The filesystem abrupt-process manager discovery test now passes against the
  new manager and concrete KV/history stores. This verifies that scenario, not
  interrupted cancellation/cleanup or all unknown-commit cases.
- Alias support is explicitly retained. WorkflowManager again supports runtime
  registration/withdrawal and alias routing for actions, streams, presence checks,
  and cancellation. Aliases reconstruct through workflow scopes rather than a
  second durable registry. Aliases cannot shadow canonical IDs or other aliases;
  starts cannot shadow aliases. Cleanup retires any remaining target aliases.
  `DuplicateAliasException` is exported. Tests preserve routing, withdrawal,
  collision, restart, and identity separation, and cover cancellation via alias.
- Latest validation: `poetry run pytest -q -o log_cli=false quest_test/test_*.py`:
  **142 passed, 3 skipped, 2 warnings** after SQL KV implementation. The three
  PostgreSQL cases skipped because `QUEST_TEST_POSTGRES_URL` was unset; PostgreSQL
  support is not verified by the SQLite results. No v3 tests were inspected or
  run. Async cleanup / GeneratorExit warnings and unobserved-future diagnostics
  remain unresolved. Log: `.agents/scratch/sql-kv-full-suite.log` (scratch, not
  durable evidence).

Still outstanding: manager argument serialization through the
application serializer, demo/optional-adapter migration, durable interrupted
cancellation/cleanup validation, and the other core/failure-policy work below.

## 1. Purpose and status

Refactor ledger persistence and WorkflowManager persistence so Quest supports memory, JSON/filesystem, SQLite, and PostgreSQL without introducing SQL-specific logic into execution core. Preserve faithful replay, record-before-act, and best-effort external-effect semantics.

**Current milestone:** the targeted History refactor, normal terminal-outcome replay, resource/external pruning, and suspension on append-write failures are implemented. Histories are retained after completion; completed user-function root steps replay their recorded outcome, while ordinary code outside recorded boundaries may reconstruct. Startup pruning removes completed step interiors and obsolete resource/external lifetimes. No Historian-owned completion purge, single-record terminal compaction, or constant record-count target is intended; manager-owned automatic cleanup is implemented separately as described below. On an append failure, the affected workflow suspends with the cause carried through task cancellation; the host explicitly reopens it to reload history. This does not convert every direct History operation into suspension or establish a general cache invalidation/unknown-commit protocol. The new manager lifecycle is now implemented against an unspecified persistent-KV dependency, with six focused in-process tests passing. The old manager definition and result store have been removed. Concrete manager-store backends, caller migration, and disk/process recovery verification remain unfinished; the broader core/action refactor is not delivered.

**Latest manager direction:** WorkflowManager owns the lifecycle of managed workflow data. Its intended public operations are `start_workflow`, `invoke_action`, and `cancel_workflow`. There is no retention option or manager-owned durable result/join facility: success and failure both trigger automatic cleanup of registration and history. Workflow authors own outcome communication/persistence. Suspension/outage preserves unfinished work for restart. `cancel_workflow` stops execution, awaits cleanup, and deletes managed data. The current implementation uses persisted tombstones plus an async monitor, not an internal cancellation workflow. These decisions supersede earlier retention-by-default and application-owned purge policies for managed workflows; direct Workflow users still own their data lifecycle.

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
- `clear` is now used by WorkflowManager for terminal cleanup and startup tombstone recovery, including on freshly constructed histories. Ledger itself clears by removing snapshot keys through apply. Preserve manager deletion capability; verify retry-safe clearing and fresh-instance deletion across actual backends before considering an API replacement.
- Use explicit `ListHistory`, not raw lists. The early raw-list compatibility-adapter proposal was superseded by the implementation instruction to migrate tests to the new class.
- Keep payloads JSON-compatible; existing Quest serializers handle application-owned Python types. Do not add pickle.

### 3.4 Manager purpose, API and data lifecycle

These are agreed semantics. The lifecycle is implemented in the manager as described in section 4; actual durability remains dependent on unfinished manager-store backends and recovery validation:

- The manager remembers and restarts workflows after suspension/outage, provides a convenient location to launch workflows and route communication, and lets applications cancel and clean up obsolete workflows.
- The primary public operations are `start_workflow`, `invoke_action`, and `cancel_workflow`; the current manager also exposes `resource_stream` and `has_workflow`. `start_workflow(workflow_id, workflow_type, *args, **kwargs)` awaits registration and opening; `invoke_action` returns the workflow invocation task; `cancel_workflow(workflow_id)` awaits the monitor after persisting cancellation and signalling suspension. There is no separate `delete_workflow`: cancellation includes deletion. Receiving an invocation task is not a durable acceptance acknowledgment.
- Manager is **not a Workflow** and must not accumulate an indefinitely growing replay history. It may use bounded, automatically cleaned-up internal workflows for durable orchestration.
- `start_workflow` durably registers the workflow before execution. Registration contains the information needed to reconstruct its workflow type and arguments.
- The manager encapsulates persistence and owns the complete lifecycle of managed workflow data. After success or failure, it automatically removes registration and history. There is no retention option, separate manager result store, or durable manager `join` facility in the current direction.
- Workflow authors are responsible for communicating failures and other outcomes to relevant targets, or depositing results in application-owned persistent storage before termination. The manager is not in the outcome-communication business and does not retain failed workflows for diagnosis.
- `cancel_workflow` permanently stops execution, awaits actual task termination and async cleanup, and removes registration and history. For an already-terminated workflow awaiting cleanup, it completes that cleanup. Cooperative asyncio cancellation is assumed, not forcibly killing arbitrary Python code.
- Persist cancellation intent before signalling. Restart must finish cancellation/cleanup rather than resume unwanted business execution. Automatic post-termination cleanup must likewise survive interruption.
- The implemented mechanism is a registration tombstone `(None, None, None)` plus an async monitor. Normal registrations hold `(workflow_type, args, kwargs)`. Cancellation writes a tombstone before signalling suspension; the monitor owns runtime cleanup. Cleanup writes a tombstone, clears history, then removes registration. Startup clears tombstoned histories before removing their registrations and never starts their business execution. Deletions must be retry-safe. Internal durable cancellation workflows were discussed but are not used; do not introduce them as an outstanding requirement. This ordering is implemented but has not yet been verified against abrupt interruption with real manager stores.
- Suspension/outage is resumable interruption, not terminal completion. Preserve unfinished workflow data and automatically resume it at manager startup. A public manual-suspend API is not required initially.
- Suspension must not append resource-withdrawal cleanup records; retain the committed path for reconstruction.
- Reject reuse of an existing ID while its registration/cleanup remains. Completed cleanup frees the ID. Coordinate deletion order and restart recovery so interruption cannot resurrect a target or attach stale history to a reused ID.
- Direct `Workflow` users, unlike manager users, own their own history lifecycle. Historian must not automatically purge history on completion.
- Preserve namespace isolation. Authentication and entitlement to present identities remain application responsibilities.

### 3.5 Root outcome replay and lifecycle ownership

Normal Workflow replay now retrieves the retained outcome of the user-function root step (structured result, `None`, or failure type/arguments) without rerunning its body. At the Historian/Workflow layer, histories remain after completion; startup step pruning continues, but completion does not clear history. Ordinary code outside recorded boundaries may reconstruct on replay.

There is no single-record terminal compaction and no constant-record-count goal. Historian/Workflow must not automatically purge history at completion: direct users own that lifecycle. WorkflowManager, however, now automatically cleans up managed history and registration after success or failure. Retained root outcomes remain useful for recovery when execution completed but manager cleanup was interrupted; they do not imply a manager retention or result-retrieval feature. This targeted behavior does not deliver the broader core/action refactor; coordinate future execution-boundary work with that direction.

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

### Implemented manager lifecycle (new milestone)

- `src/quest/manager.py` now contains only the new WorkflowManager; the author removed the old definition. It takes workflow/history factories, an unspecified `persistent_kv_store`, and an optional serializer, not BlobStorage or a SQL engine.
- The KV dependency currently assumes synchronous `items()` and membership checks over a readable view, plus awaited `put` and `remove`. Its formal protocol, initialization/loading, cache/commit/error semantics, namespace setup, argument serialization, and concrete backends are not yet delivered. Normal registrations are `(workflow_type, args, kwargs)`; `(None, None, None)` is the cleanup/cancellation tombstone.
- Registration is awaited before workflow opening. A manager lock serializes duplicate checks, registration, cancellation intent and storage cleanup. No lock is held while awaiting execution or monitor termination; the current simple lock does cover storage I/O and workflow opening.
- `_ManagedWorkflow` groups workflow, history, monitor and lifecycle flags. Monitors await real execution, consume/log workflow failures rather than store outcomes, preserve resumable suspension, and own terminal cleanup. Successful cleanup retires the runtime entry and frees its ID.
- `cancel_workflow` writes intent before stopping execution through Workflow context exit, then shields its monitor wait. A per-entry context-close guard prevents completion/cancellation/shutdown from closing the Workflow context twice.
- Shutdown rejects new starts, snapshots entries, signals suspension, drains monitors, and collects all monitor exceptions (including unexpected cancellation) before raising an error group. Expected workflow suspension is classified within the monitor, not filtered from gather results.
- Startup finishes tombstone cleanup in history-before-registration order. Runtime cleanup uses tombstone-before-history-before-registration ordering. This provides the intended recovery mechanism, not proof of crash durability.
- `_results`, `_store_result`, old retention/join/result APIs and separate deletion were removed with the old manager. Existing callers/tests/demos have not all migrated and still reference the old constructor/semantics.
- `quest_test/test_manager_lifecycle.py` has six passing public-API tests using a test-owned MemoryKV and ListHistory. These prove in-process lifecycle/replay only; see section 7 for coverage and limits.

## 5. What is not implemented or verified

- A formal manager/KV-storage interface or production memory/filesystem/SQL implementations, including namespace wiring and serialization of registration arguments.
- Actual disk/process verification of registration-before-execution and interrupted cancellation/cleanup. MA13 remains open: the old abrupt-process failure is historical evidence, not a fresh result against this manager. Do not claim it fixed from in-process tests.
- Migration of existing manager factories, tests, demos and any supported optional adapters; deprecated persistence API removal remains blocked on that migration.
- The broader core/action refactor.
- A universal suspension adapter for History operations outside append writes through `Ledger.add_record`; general cache invalidation and unknown-commit/crash recovery policy. Startup load/pruning errors intentionally propagate before execution and are resolved policy, not outstanding suspension work.
- Resolution of async cleanup warnings; full PostgreSQL verification; fresh-process terminal-outcome coverage; performance guarantees, distributed ownership or corruption/power-loss recovery guarantees.

Normal root-outcome replay and resource/external pruning are implemented as described above; do not list root retention or single-record compaction as outstanding. Do not claim all core issues are addressed.

Do not infer those capabilities from the successful History tests.

Current manager facts are recorded in section 4. The immediate next bounded slice is to define and implement the KV-store contract/backends, then migrate callers and verify actual recovery. Do not reimplement the completed monitor/lifecycle refactor. Review edge cases as concrete storage is integrated: registration/open failures, cleanup failures and retry, cancellation after a monitor has already ended on suspension, partial startup failure, shutdown interruption, and action routing during terminal cleanup. The focused tests do not establish all of these paths.

## 6. Recommended staged work

### Phase A — confirm the next boundary with the author

Discuss one item at a time; do not ask the author to approve a large implementation package.

1. Define the manager-store protocol and how it is paired with each history implementation. Do not force every backend to masquerade as SQL or expose SQL sessions in core.
2. Use the implemented start/invoke/cancel surface as the current baseline, with manager-owned cleanup and no retention or separate delete API. Settle how persistence setup encapsulates both registrations and histories, including fresh-history deletion, without moving lifecycle policy into Historian.
3. Build on the implemented tombstone/monitor cleanup mechanism rather than reopening orchestration design by default. Specify KV commit/publication, load and retry semantics, then verify interrupted cleanup and ID reuse without assuming cross-store crash-atomic deletion. Append-write suspension and startup load/pruning error propagation remain as previously agreed.
4. Coordinate the broader core/action refactor with any future execution-boundary changes; normal terminal replay is implemented and single-record compaction is not a goal.

Other queued choices: detailed API signatures; aliases durability/collision rules if aliases are retained; optional schema setup controls; obsolete AWS adapter disposition. Public suspend is not a required initial feature. Retention, a durable manager join/result facility, and separate deletion are not current requirements.

### Phase B — maintain and extend terminal replay

Normal retained-outcome replay is implemented and covered for structured result, `None`, failure type/arguments, nested tasks, repeated reopening, and accepted external action with nested effects. Preserve it for standalone workflows and recovery before manager cleanup. Do not add single-record terminal compaction or Historian-owned completion purge; manager-owned terminal cleanup is separate. If changing the recorded execution boundary as part of the broader core/action refactor, preserve these replay guarantees and explicitly test crash/reopen behavior. Fresh-process terminal-outcome coverage remains unverified.

### Phase C — manager storage and durable registration

- Formalize the KV interface used by the implemented manager: readable registration snapshots/membership, awaited writes/removals, initialization/loading, commit/cache publication and failure behavior. Define JSON-compatible registration serialization through the existing serializer conventions rather than assuming the in-memory tuple/argument representation is directly persistable. Pair it with history creation/loading/deletion and namespace setup so the manager encapsulates managed data.
- Implement memory, filesystem and SQL stores. Reuse safety-critical filesystem helpers, not the deprecated generic blob abstraction. Keep SQL implementations optional and share the application engine with SQLHistory where desired.
- Registration-before-opening, duplicate serialization and startup argument reconstruction are implemented at manager level. Verify them with concrete stores, fresh objects/processes and namespace isolation. Keep explicit caller-owned engine lifecycle.
- Terminal cleanup ordering is implemented. Verify actual interrupted cleanup and retry safety rather than rebuilding it. Do not add a retention option, terminal-result table, or unregistered-history outcome lookup API.
- Close MA13 without weakening its abrupt-process assertions. Manager shutdown must not be the only persistence boundary.

### Phase D — cancellation, automatic cleanup and shutdown (implemented baseline; durable validation pending)

- Preserve the implemented monitor-owned cleanup and tombstone-first cancellation sequence. Verify that cancellation waits for actual task termination/async cleanup and that abrupt interruption after intent cannot restart unwanted business execution, using real stores.
- Validate retry-safe deletion, interrupted terminal cleanup and ID reuse. Startup tombstone cleanup is implemented; no internal cancellation-workflow infrastructure is required by the current approach.
- The old result/retention/separate-deletion paths are removed from manager.py. Migrate callers/tests that depend on them; do not restore them merely to satisfy obsolete assertions. Coordinate intentional public-API test changes with the author.
- Shutdown admission control, suspension, monitor draining and exception aggregation are implemented and have focused in-process coverage. Extend only for meaningful uncovered contracts, including interruption and failure paths as needed; do not incidentally change unrelated author-managed task lifetime contracts.

### Phase E — storage failure policy

Append-write failure suspension is already implemented through `Ledger.add_record`; keep future work bounded and agree any expanded scope explicitly:

- Startup load/pruning failure policy is resolved: propagate errors to the host and abort opening before execution starts. No suspension conversion or dedicated straight-line exception-propagation test is needed; revisit if startup ordering or error handling changes. Classify any other direct-History failures only as needed.
- Preserve the existing behavior of suspending only the affected workflow and carrying the cause through task cancellation. Manager-level durable suspension semantics are not delivered.
- Define any broader stale-cache and cancellation/unknown-commit policy only if required. Explicit host reopen reloads durable history; there is no retry loop or storage redesign requirement.
- The public-API filesystem test injects an `os.replace` failure on the append path. It does not cover unknown-commit/crash fault injection; agree any further low-level tests before adding them.

### Phase F — remove the prototype and finish validation

- Remove deprecated blob classes and exports only after manager factories, tests, demos and any supported optional adapters no longer use them.
- History.clear now serves manager cleanup and tombstone recovery; do not remove it as unused. Verify its fresh-instance/retry semantics for each backend, or agree a replacement deletion capability before changing it.
- Update public examples and factories. Keep implementation-specific imports optional and no hidden SQL requirement for ListHistory/filesystem execution.
- Run SQLite and PostgreSQL coverage; if PostgreSQL is unavailable, report skips instead of claiming support is verified.
- Update this plan, the test plan and relevant backlog items with precise completed/deferred scope.

## 7. Validation and baseline

### Latest observed full run

```sh
poetry run pytest -q -o log_cli=false quest_test/test_*.py
```

The shell selects root-level files only; no v3 discovery. The latest full run reported **152 cases: 142 passed, 2 failed, 8 skipped, 1 warning**. PostgreSQL was among the optional skipped coverage; `QUEST_TEST_POSTGRES_URL` was not configured. No fresh-process terminal-outcome test was run. No new test run was performed solely to update this document.

Failures from that historical run (CX04 has since been resolved; MA13 remains unverified against the new manager and its old caller still needs migration):

- `quest_test/test_manager.py::test_manager_discovers_unfinished_workflow_after_abrupt_process_exit`: a completed-step witness exists, but the fresh manager cannot discover registration (`KeyError: 'durable'`). This is the known MA13 gap tracked in [revisit-persistence](../backlog/revisit-persistence.md), not the resolved ordinal race.

**CX04 — resolved, not outstanding:** `quest_test/test_integration.py::test_accepted_resource_action_replays_nested_effect_and_publishes_confirmation` now uses standalone public `Workflow` with retained `PersistentHistory`; it does not await the intentionally non-terminating root service. It verifies recovery of an accepted action, suppression of a completed nested effect, and publication of confirmation after reopening. Focused test: **1 passed in 0.09s**. The full integration module: **4 passed in 0.13s**. Both runs emitted the known `Historian._run` `coroutine ignored GeneratorExit`/pending-task cleanup warning; this remains unresolved. These are new focused results, not a rerun of the historical full suite.

Focused pruning/step/task validation plus the targeted terminal external-action replay: **24 passed, 1 warning**. The full and focused counts are separate runs, not cumulative evidence.

The full run emitted a `PytestUnraisableExceptionWarning` from a `Historian._run` coroutine (`RuntimeError: coroutine ignored GeneratorExit`) during resource cleanup. The earlier focused run also emitted an unraisable coroutine cleanup warning. Async cleanup warnings remain unresolved; do not treat passing assertions as fixing them. Resource-stream diagnostics remain separate from the old manager result-task machinery, which has since been removed. Removal of that machinery does not establish that the underlying async diagnostics are fixed.

### Subsequent focused persistence-error verification

After the historical full run above, the main agent reported:

```sh
poetry run pytest -q -o log_cli=false quest_test/test_persistence.py
```

Result: **5 passed in 0.30s**, including `test_filesystem_write_failure_suspends_workflow`. This focused public-API test permits a low-level `os.replace` fault injection, verifies the filesystem append-write failure is exercised, and observes that the workflow task finishes as cancelled. It does not retain a separate managed-child cleanup witness or cover unknown-commit/crash behavior. Startup load/pruning errors intentionally propagate before execution; a dedicated test of that straight-line propagation is not required. This is additive focused evidence, not a new full-suite run; the historical full-run counts and failures above remain the last full baseline. This focused pass does not establish that the earlier cleanup warnings are fixed.

The repeat-run numbers for the resolved SQL race came from the other session and are separate evidence, not a new full run performed while writing this plan. Reverify after code changes.

### Subsequent focused manager-lifecycle verification

```sh
poetry run pytest -q -o log_cli=false quest_test/test_manager_lifecycle.py
```

Latest observed result after test improvements: **6 passed in 0.12s**. No full suite was rerun for this milestone or solely to update this document. Existing shared test factories and demos still use the old manager constructor, so the historical full-suite result is not a current compatibility baseline.

The tests use only public Quest imports and actual workflow execution, with a test-owned MemoryKV and retained ListHistory. They cover success/failure cleanup, ID reuse, cancellation waiting for an async finally block, graceful suspension/reopening with positional and keyword arguments, concurrent duplicate starts across a yielding registration write, startup tombstone cleanup, and shutdown waiting for a peer workflow's async cleanup despite another monitor's cleanup error. Tests now use failure-safe context/task/gate cleanup and meaningful phase comments. These are in-process tests: no filesystem, SQL, fresh-process or abrupt-outage guarantee is established.

A narrow FailingHistory adapter injects a clear failure. The author explicitly approved mocks for narrowly scoped fault handling when naturally producing the fault is overly awkward or difficult. Execution/replay machinery is still real.

The passing run prints **`Future exception was never retrieved`** from Historian's failure handling. The monitor consumes/logs the workflow task failure, but a separate underlying future remains unobserved. This diagnostic is unresolved and is distinct from the older GeneratorExit/pending-task warnings; do not claim either fixed.

### Tests to preserve and extend

- Real public API execution rather than mocked execution/replay machinery. Narrow mocks/adapters are appropriate for fault handling when creating the real fault is overly awkward or difficult, as explicitly approved by the author. Every test needs a scenario comment and useful phase/coordination comments.
- Existing step/task/resource/action behavior assertions should survive internal changes unless the author explicitly changes the corresponding API semantics.
- History backend tests cover keys/order, atomic mixed apply, bulk pruning, reload after ordinal gaps/full deletion, namespace isolation, concurrency, real workflow replay and pending external requests.
- `test_sql_history.py` intentionally retains one observable atomicity/cache-consistency test with real SQLite insert failure. Do not restore exact index/type assertions or survivor-rewrite tests merely to pin implementation details.
- Preserve the new manager's focused lifecycle coverage and extend it to actual manager-store backends: registration before act, restart of unfinished workflows, duplicate rejection, automatic registration/history cleanup after both success and failure, permanent cancellation with awaited async cleanup, interrupted cancellation/terminal-cleanup recovery, ID reuse after cleanup, and namespace isolation. No retention, internal cancellation-workflow, or durable manager join/result tests are required by the current direction.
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
| New manager lifecycle (in-process) | `quest_test/test_manager_lifecycle.py` |
| Existing manager/recovery tests (caller migration pending) | `quest_test/test_manager.py`, `test_persistence.py`, `test_process_recovery.py`, `test_integration.py` under `quest_test/` |

Start by asking the author which bounded next phase they want to work through. Do not reimplement completed History work or begin the whole manager/core redesign solely from this handoff.

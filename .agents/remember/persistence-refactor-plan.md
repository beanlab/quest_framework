# Quest persistence refactor: plan and session handoff

## Latest status: KV storage, manager recovery, aliases, and validation

History and KV backends, the current manager lifecycle, alias routing, and the
root-level test migration are implemented. Remaining work and verification limits
are listed in section 5; do not reopen completed work as an implementation task.

- `persistence.py` now defines the async `KeyValueStore` protocol with string
  keys, JSON-compatible values, committed `put`/`remove`, async `has_key`, and
  detached `items` snapshots. JSONValue also admits tuples, which persistent
  JSON roundtrips as lists; it does not support arbitrary Python serialization.
  `InMemoryKeyValueStore` and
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
- Legacy blob and PersistentHistory classes/exports have been removed, along with
  `quest_test/test_storage.py` and its obsolete blob suite. Demos and optional
  adapters remain unmigrated.
- General tests now use official in-memory persistence. Filesystem and SQLite
  have targeted backend-specific tests, including durable workflow replay. Broad
  backend multiplication of general history/terminal tests was removed at the
  author's request. PostgreSQL was not exercised by the refreshed suite.
- Manager tests use the current constructor, ID-first start arguments, automatic
  success/failure cleanup, and cancellation; manager result-retention and separate
  delete API tests are removed. Host coordination replaces manager result lookup.
  Narrow coordination/fault adapters wrap real persistence/execution where needed.
- MA13 filesystem abrupt-process manager discovery now passes with real stores.
  This does not verify interrupted cancellation/cleanup or SQL abrupt-process
  recovery.
- Alias support is explicitly retained. WorkflowManager again supports runtime
  registration/withdrawal and alias routing for actions, streams, presence checks,
  and cancellation. Aliases reconstruct through workflow scopes rather than a
  second durable registry. Aliases cannot shadow canonical IDs or other aliases;
  starts cannot shadow aliases. Cleanup retires any remaining target aliases.
  `DuplicateAliasException` is exported. Tests preserve routing, withdrawal,
  collision, restart, and identity separation, and cover cancellation via alias.
- Latest validation: `poetry run pytest -q -o log_cli=false quest_test/test_*.py`:
  **142 passed, 3 skipped, 2 warnings in 5.31s** after SQL KV implementation. The three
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

**Current milestone:** keyed History, normal terminal-outcome replay, resource/external pruning, and suspension on append-write failures are implemented. Histories remain after standalone workflow completion; completed user-function root steps replay their recorded outcome, while ordinary code outside recorded boundaries may reconstruct. Startup pruning removes completed step interiors and obsolete resource/external lifetimes. No Historian-owned completion purge, single-record terminal compaction, or constant record-count target is intended; manager-owned automatic cleanup is separate. An append failure suspends the affected workflow with the cause carried through task cancellation; the host explicitly reopens it to reload history. This does not convert every direct History operation into suspension or establish a general cache invalidation/unknown-commit protocol. The manager lifecycle and memory/filesystem/SQL KV stores are implemented; root tests and factories are migrated, and MA13 filesystem abrupt-process discovery passes. Registration-argument serialization through the application serializer, demos/optional adapters, interrupted cancellation/cleanup validation, and the broader core/action refactor remain unfinished.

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
- WorkflowManager has different persistence needs and depends on the separate, backend-neutral async `KeyValueStore` interface.
- Keep memory and JSON/filesystem options. Memory, filesystem, and SQL manager KV implementations are delivered; do not propose reimplementing them.
- SQL implementations of History and manager storage can share an application-provided SQLAlchemy `AsyncEngine`. Workflow still receives a History; the manager receives a manager store, not SQLAlchemy directly. The caller owns the engine.
- This separation supersedes the early preference for requiring one combined persistence provider. The current manager constructor/factories are implemented; no combined provider or factory redesign is required.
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

These are agreed semantics. The lifecycle and memory/filesystem/SQL KV backends are implemented as described in section 4. Filesystem abrupt-process discovery passes; interrupted cancellation/cleanup and SQL abrupt-process recovery remain unverified:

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

## 4. Implemented persistence and manager milestones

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
- Legacy `BlobStorage`, `PersistentHistory`, `LocalFileSystemBlobStorage`, and `InMemoryBlobStorage` implementations and exports have been removed. Do not label them deprecated-but-present or recommend their removal again.

### Startup-pruning and terminal-replay coverage and remaining limits

- `quest_test/test_pruning.py` covers obsolete descendant resource/external work across nested completed scopes and reused names; continuing-only and empty invocations are preserved; mixed obsolete/continuing invocation dependencies raise `ValueError` before mutation; component-prefix-colliding interleaved external siblings survive. Obsolete lifetimes are unioned before invocation classification; deletion is one atomic apply.
- Resource creation IDs are unique via the shared `UniqueIdHandler`; each resource operation's `entry_id` is the exact creation resource ID, and `task_id` identifies the caller. No new record field or payload envelope was added. Record types are centralized in `core/record_types.py`; state removal is `remove_state`.
- `quest_test/test_terminal_reopen.py` verifies structured success, `None`, failure type/arguments, nested task success/failure, repeated opens, and accepted external-action replay with nested effects using ListHistory. Focused filesystem/SQLite tests separately verify durable workflow replay. Optional PostgreSQL cases are in `test_sql_key_value_store.py` and skipped in the latest run.
- Existing step/task regressions cover nested/prefix-colliding scopes, interleaved sibling work, and incomplete sibling retry. The fresh-process terminal outcome case has not been added; backend replay tests are not proof of abrupt-process manager recovery.
- The current algorithm's large-history performance is unmeasured. Append-write failures through `Ledger.add_record` suspend the affected workflow, covered by the focused filesystem replacement-failure test. Startup load/pruning errors intentionally propagate and abort opening before execution starts; they do not need suspension conversion or a dedicated exception-propagation test. Unknown-commit/crash fault injection and a general cache invalidation protocol are not implemented or tested. Async cleanup warnings also remain unresolved; the focused pass does not verify them fixed.

### Fixed intermittent SQL recovery issue

The intermittent pending-action replay failure is resolved. During suspension, direct `Action.__aexit__` had unconditionally recorded action withdrawal while a new SQLHistory instance reopened the namespace. Old cleanup and new replay raced at the same ordinal. The document backend could hide the same overlapping-writer issue as last-writer-wins data loss.

The fix skips Action withdrawal on Quest suspension, consistent with State/Resource. No settling waits, collision retries, relaxed uniqueness or SQL schema changes were used. The author confirmed the fix from another session. That session reported 20/20 exact SQLite recovery runs and 5/5 focused suite repetitions without background uniqueness errors; these counts predate the subsequent test simplification.

### KeyValueStore contract and concrete stores

```python
class KeyValueStore(Protocol):
    async def put(self, key: str, value: JSONValue) -> None: ...
    async def remove(self, key: str) -> None: ...
    async def has_key(self, key: str) -> bool: ...
    async def items(self) -> list[tuple[str, JSONValue]]: ...
```

- Construction performs no I/O. No public load call is needed; operations perform required setup/loading themselves. Writes return after commit; absent deletion is harmless and repeatable. `items()` returns an unordered detached snapshot, not a live view. Existence checks do not reserve keys; the manager lock serializes check-then-register.
- Same-instance operations serialize; exclusive namespace ownership remains the application's responsibility. Failed/cancelled writes do not promise rollback. The protocol is not an unknown-commit recovery mechanism.
- `InMemoryKeyValueStore()` owns copied instance data. `FileSystemKeyValueStore(root_folder)` uses per-key opaque filenames, atomic JSON replacement and directory-synced deletion; offloaded operations finish before releasing its lock, including on cancellation.
- `SQLKeyValueStore(namespace, engine)` stores `(namespace, key, payload)` rows in `quest_key_values_v1`, creates/validates its table lazily, and publishes initialization only after commit. Replacements delete/insert within one transaction; failed inserts roll back prior deletion. Reads query SQL directly; there is no cache to invalidate. Only the requested namespace/key is changed.
- `create_history_engine` can construct an engine shared by both SQL interfaces. Applications own disposal. Import SQL offerings from `quest.extras.sql`; importing `quest` or using memory/filesystem does not require SQL dependencies.

### Implemented manager lifecycle

- `src/quest/manager.py` contains the current WorkflowManager. It takes workflow/history factories, a `KeyValueStore`, and an optional serializer, not a SQL engine.
- The formal async `KeyValueStore` protocol and memory, filesystem, and SQL implementations are delivered. They use string keys and supported JSON-compatible values (including tuple values in the in-memory type; JSON roundtrip converts tuples to lists), not arbitrary Python serialization. Normal in-memory registrations are `(workflow_type, args, kwargs)`; `(None, None, None)` is the cleanup/cancellation tombstone. Registration-argument serialization through the application serializer remains pending.
- Registration is awaited before workflow opening. A manager lock serializes duplicate checks, registration, cancellation intent and storage cleanup. No lock is held while awaiting execution or monitor termination; the current simple lock does cover storage I/O and workflow opening.
- `_ManagedWorkflow` groups workflow, history, monitor and lifecycle flags. Monitors await real execution, consume/log workflow failures rather than store outcomes, preserve resumable suspension, and own terminal cleanup. Successful cleanup retires the runtime entry and frees its ID.
- `cancel_workflow` writes intent before stopping execution through Workflow context exit, then shields its monitor wait. A per-entry context-close guard prevents completion/cancellation/shutdown from closing the Workflow context twice.
- Shutdown rejects new starts, snapshots entries, signals suspension, drains monitors, and collects all monitor exceptions (including unexpected cancellation) before raising an error group. Expected workflow suspension is classified within the monitor, not filtered from gather results.
- Startup finishes tombstone cleanup in history-before-registration order. Runtime cleanup uses tombstone-before-history-before-registration ordering. This provides the intended recovery mechanism, not proof of crash durability.
- `_results`, `_store_result`, old retention/join/result APIs and separate deletion are removed. Current manager factories and root-level tests use the new API; demos and optional adapters remain unmigrated.
- `quest_test/test_manager_lifecycle.py` has six passing public-API tests using official InMemoryKeyValueStore/ListHistory with narrow coordination/fault adapters. These prove in-process lifecycle/replay only. Separate filesystem process and SQL manager tests establish the bounded durable scenarios described in section 7.

## 5. What remains or is not verified

- Manager registration-argument serialization through the application serializer.
- Migration/disposition of demos and optional adapters; do not propose removing already-removed blob/PersistentHistory APIs again.
- Real interrupted cancellation and terminal-cleanup recovery tests. MA13 filesystem abrupt-process discovery now passes with real KV/history stores, but this is not evidence for interrupted cleanup/cancellation or SQL abrupt-process recovery.
- The broader core/action refactor.
- Failures and retry behavior around registration/open/cleanup, partial startup, shutdown interruption, and actions during terminal cleanup need targeted review/tests; manager constructor, factories, and lifecycle are already implemented and are not a redo task.
- PostgreSQL remains unverified (three tests skipped because `QUEST_TEST_POSTGRES_URL` was unset); registration/open/cleanup retry and partial startup paths remain limited. Existing GeneratorExit/pending-task cleanup warnings and unobserved Future exception diagnostics are unresolved.
- A universal suspension adapter for History operations outside `Ledger.add_record` append writes, general cache invalidation/unknown-commit recovery, fresh-process terminal-outcome coverage, performance guarantees, distributed ownership, and corruption/power-loss guarantees are not established. Startup load/pruning errors intentionally propagate before execution and are resolved policy.

Normal root-outcome replay and resource/external pruning are implemented; root retention and single-record compaction are not outstanding. Do not infer additional capabilities from passing tests.

## 6. Recommended staged work

### Phase A — confirm the next boundary with the author

Discuss one item at a time; do not ask the author to approve a large implementation package.

1. Complete serialization of manager registration arguments through the application serializer; the protocol and backends are implemented. Do not introduce arbitrary Python serialization.
2. Migrate demos and determine disposition/migration for optional adapters. Keep the implemented manager constructor, factories, lifecycle, start/invoke/cancel surface, and manager-owned cleanup as the baseline; do not redesign persistence setup or add retention/delete APIs.
3. Build on the implemented tombstone/monitor cleanup mechanism rather than reopening orchestration design. Focus remaining durable verification on interrupted cleanup/cancellation and ID reuse without assuming cross-store crash-atomic deletion. Append-write suspension and startup load/pruning error propagation remain as previously agreed.
4. Coordinate the broader core/action refactor with any future execution-boundary changes; normal terminal replay is implemented and single-record compaction is not a goal.

Remaining choices include registration-argument serialization details and demos/optional-adapter migration or disposition. Alias support and collision behavior are settled and implemented (runtime scopes reconstruct aliases on replay). Public suspend is not required. Retention, durable manager join/result, and separate deletion are not current requirements.

### Phase B — maintain and extend terminal replay

Normal retained-outcome replay is implemented and covered for structured result, `None`, failure type/arguments, nested tasks, repeated reopening, and accepted external action with nested effects. Preserve it for standalone workflows and recovery before manager cleanup. Do not add single-record terminal compaction or Historian-owned completion purge; manager-owned terminal cleanup is separate. If changing the recorded execution boundary as part of the broader core/action refactor, preserve these replay guarantees and explicitly test crash/reopen behavior. Fresh-process terminal-outcome coverage remains unverified.

### Phase C — manager storage and durable registration

- The formal KV interface and memory, filesystem, and SQL stores are implemented. Do not reimplement these. Complete registration-argument serialization through application serializer conventions; do not assume in-memory tuples/arguments serialize directly.
- Registration-before-opening, duplicate checks and reconstruction from the in-memory registration tuple are implemented at manager level. Application-serializer persistence of registration arguments remains pending. Filesystem abrupt-process discovery passes; do not generalize this to SQL process recovery or interrupted cleanup. Preserve namespace isolation and caller-owned engine lifecycle.
- Terminal cleanup ordering is implemented. Verify retry and actual interrupted cleanup rather than rebuilding manager lifecycle. Do not add retention, a terminal-result table, or an unregistered-history outcome lookup API.
- Preserve the passing MA13 abrupt-process assertions. Manager shutdown must not be the only persistence boundary.

### Phase D — cancellation, automatic cleanup and shutdown (implemented baseline; durable validation pending)

- Preserve the implemented monitor-owned cleanup and tombstone-first cancellation sequence. Verify that cancellation waits for actual task termination/async cleanup and that abrupt interruption after intent cannot restart unwanted business execution, using real stores.
- Validate retry-safe deletion, interrupted terminal cleanup and ID reuse. Startup tombstone cleanup is implemented; no internal cancellation-workflow infrastructure is required by the current approach.
- The old result/retention/separate-deletion paths are removed from manager.py and root tests are migrated. Migrate remaining demo/adapter callers; do not restore removed APIs merely to satisfy obsolete code.
- Shutdown admission control, suspension, monitor draining and exception aggregation are implemented and have focused in-process coverage. Extend only for meaningful uncovered contracts, including interruption and failure paths as needed; do not incidentally change unrelated author-managed task lifetime contracts.

### Phase E — storage failure policy

Append-write failure suspension is already implemented through `Ledger.add_record`; keep future work bounded and agree any expanded scope explicitly:

- Startup load/pruning failure policy is resolved: propagate errors to the host and abort opening before execution starts. No suspension conversion or dedicated straight-line exception-propagation test is needed; revisit if startup ordering or error handling changes. Classify any other direct-History failures only as needed.
- Preserve the existing behavior of suspending only the affected workflow and carrying the cause through task cancellation. General manager handling/retry policy for persistence failures such as registration/open/cleanup remains unverified.
- Define any broader stale-cache and cancellation/unknown-commit policy only if required. Explicit host reopen reloads durable history; there is no retry loop or storage redesign requirement.
- The public-API filesystem test injects an `os.replace` failure on the append path. It does not cover unknown-commit/crash fault injection; agree any further low-level tests before adding them.

### Phase F — migrate remaining integrations and finish validation

- Blob/PersistentHistory classes and exports are already removed; do not repeat this removal. Migrate demos and decide disposition/migration for optional adapters.
- `History.clear` serves manager cleanup and tombstone recovery. Preserve it and test fresh-instance/retry semantics where relevant.
- Keep implementation-specific SQL imports optional and no hidden SQL requirement for memory/filesystem execution.
- PostgreSQL remains unverified: run configured coverage when available and report skips otherwise. Test actual interrupted cancellation/terminal cleanup; do not claim SQL abrupt-process recovery without a test.
- Update this plan, the test plan and relevant backlog items with precise completed/deferred scope.

## 7. Validation and baseline

### Latest observed full run (authoritative)

```sh
poetry run pytest -q -o log_cli=false quest_test/test_*.py
```

The shell selects root-level files only; no v3 discovery. Latest result: **142 passed, 3 skipped, 2 warnings in 5.31s** (log `.agents/scratch/sql-kv-full-suite.log`). The three PostgreSQL tests skipped because `QUEST_TEST_POSTGRES_URL` was unset; PostgreSQL is not verified. No new test run was performed solely to update this document. No v3 tests were inspected or run. Earlier counts below are historical and are not the latest baseline.

Historical full-run failures and fixes (not current failures): CX04 is resolved. The earlier MA13 failure is resolved by the current filesystem abrupt-process manager discovery test with real stores; this does not verify interrupted cancellation/cleanup or SQL abrupt-process recovery.

- Historical MA13 failure: `quest_test/test_manager.py::test_manager_discovers_unfinished_workflow_after_abrupt_process_exit` previously found a completed-step witness but failed to discover registration (`KeyError: 'durable'`). The current filesystem test passes with real stores. The backlog entry may retain historical context; it is not a current failure.

**CX04 — resolved, not outstanding:** `quest_test/test_integration.py::test_accepted_resource_action_replays_nested_effect_and_publishes_confirmation` now uses standalone public `Workflow` with retained `ListHistory`; it does not await the intentionally non-terminating root service. It verifies recovery of an accepted action, suppression of a completed nested effect, and publication of confirmation after reopening. Focused test: **1 passed in 0.09s**. The full integration module: **4 passed in 0.13s**. Both runs emitted the known `Historian._run` `coroutine ignored GeneratorExit`/pending-task cleanup warning; this remains unresolved. Those focused counts are historical; the migrated ListHistory version passes in the latest full suite.

Focused pruning/step/task validation plus the targeted terminal external-action replay: **24 passed, 1 warning**. The full and focused counts are separate runs, not cumulative evidence.

The full run emitted a `PytestUnraisableExceptionWarning` from a `Historian._run` coroutine (`RuntimeError: coroutine ignored GeneratorExit`) during resource cleanup. The earlier focused run also emitted an unraisable coroutine cleanup warning. Async cleanup warnings remain unresolved; do not treat passing assertions as fixing them. Resource-stream diagnostics remain separate from the old manager result-task machinery, which has since been removed. Removal of that machinery does not establish that the underlying async diagnostics are fixed.

### Historical focused persistence-error verification

Before the current store/test migration, the main agent reported:

```sh
poetry run pytest -q -o log_cli=false quest_test/test_persistence.py
```

Result: **5 passed in 0.30s**, including `test_filesystem_write_failure_suspends_workflow`. This focused public-API test permits a low-level `os.replace` fault injection, verifies the filesystem append-write failure is exercised, and observes that the workflow task finishes as cancelled. It does not retain a separate managed-child cleanup witness or cover unknown-commit/crash behavior. Startup load/pruning errors intentionally propagate before execution; a dedicated test of that straight-line propagation is not required. This is additive focused evidence from the historical point in time, not the latest full-suite run recorded above. This focused pass does not establish that the earlier cleanup warnings are fixed.

The repeat-run numbers for the resolved SQL race came from the other session and are separate evidence, not a new full run performed while writing this plan. Reverify after code changes.

### Historical focused manager-lifecycle verification

```sh
poetry run pytest -q -o log_cli=false quest_test/test_manager_lifecycle.py
```

Historical focused result after test improvements: **6 passed in 0.12s**. Those six cases also pass in the latest full suite; the historical focused timing is not a current full-suite baseline. No tests were rerun solely for this documentation update.

At that historical point, the tests used public Quest imports and actual workflow execution with a test-owned MemoryKV and retained ListHistory; the current version wraps the official InMemoryKeyValueStore for coordination instead. They cover success/failure cleanup, ID reuse, cancellation waiting for an async finally block, graceful suspension/reopening with positional and keyword arguments, concurrent duplicate starts across a yielding registration write, startup tombstone cleanup, and shutdown waiting for a peer workflow's async cleanup despite another monitor's cleanup error. Tests now use failure-safe context/task/gate cleanup and meaningful phase comments. These are in-process tests: no filesystem, SQL, fresh-process or abrupt-outage guarantee is established.

A narrow FailingHistory adapter injects a clear failure. The author explicitly approved mocks for narrowly scoped fault handling when naturally producing the fault is overly awkward or difficult. Execution/replay machinery is still real.

The passing run prints **`Future exception was never retrieved`** from Historian's failure handling. The monitor consumes/logs the workflow task failure, but a separate underlying future remains unobserved. This diagnostic is unresolved and is distinct from the older GeneratorExit/pending-task warnings; do not claim either fixed.

### Tests to preserve and extend

- Real public API execution rather than mocked execution/replay machinery. Narrow mocks/adapters are appropriate for fault handling when creating the real fault is overly awkward or difficult, as explicitly approved by the author. Every test needs a scenario comment and useful phase/coordination comments.
- Existing step/task/resource/action behavior assertions should survive internal changes unless the author explicitly changes the corresponding API semantics.
- History backend tests cover keys/order, atomic mixed apply, bulk pruning, reload after ordinal gaps/full deletion, namespace isolation, concurrency, real workflow replay and pending external requests.
- `test_sql_history.py` intentionally retains one observable atomicity/cache-consistency test with real SQLite insert failure. Do not restore exact index/type assertions or survivor-rewrite tests merely to pin implementation details.
- Preserve manager lifecycle coverage. Filesystem MA13 and SQL KV manager suspend/reopen/cleanup already exercise real stores. Remaining durable tests should target interrupted cancellation/terminal cleanup and failure/retry paths, with namespace isolation and ID reuse as needed; do not propose redoing delivered store implementations. No retention, internal cancellation-workflow, or durable manager join/result tests are required.
- Use real files/databases and fresh objects/processes where continuity is claimed. ListHistory reuse is ephemeral replay, not durable reload. Keep clocks/gates bounded; no arbitrary sleeps or mandatory suspension-settling waits to mask races.
- Test normal, exceptional, suspended and cancelled paths, including meaningful resource-bearing concurrent cases. Account for accepted external actions and observer timing without demanding every intermediate snapshot.
- Preserve the best-effort external-effect/idempotency tests. Stronger storage consistency does not imply exactly-once external calls.
- Use file-backed SQLite for durability/recovery; in-memory DBs cannot establish it. PostgreSQL tests must not drop shared unrelated schemas/data.

## 8. Source map

| Area | Main locations |
| --- | --- |
| History contract, wrappers | `src/quest/core/history.py` |
| Keyed history and KeyValueStore protocol; memory/filesystem stores | `src/quest/persistence.py` |
| SQL history, SQLKeyValueStore, engine helper, schemas | `src/quest/extras/sql.py` |
| Current manager and factories | `src/quest/manager.py`, `quest_test/testing_utils.py`, `src/demos/many_workflows.py` |
| Historian setup, root execution, external replay | `src/quest/core/historian.py` |
| Ledger, gates, steps, startup pruning | `core/ledger.py`, `core/replay_stream.py`, `core/step_handler.py`, `core/pruning.py` under `src/quest/` |
| Tasks/resources/suspension | `core/tasks.py`, `core/resources.py`, `core/suspension.py` under `src/quest/` |
| Suspension-aware scope cleanup | `src/quest/authoring/decorators.py` |
| Standalone wrapper / exports | `src/quest/core/workflow.py`, `src/quest/__init__.py` |
| History and SQL correctness tests | `quest_test/test_history.py`, `quest_test/test_sql_history.py`, `quest_test/test_key_value_store.py`, `quest_test/test_sql_key_value_store.py` |
| Startup pruning and interleaved-task replay tests | `quest_test/test_pruning.py`, `quest_test/test_step.py`, `quest_test/test_task.py` |
| Retained terminal outcome replay | `quest_test/test_terminal_reopen.py` |
| Manager lifecycle and alias routing | `quest_test/test_manager_lifecycle.py`, `quest_test/test_alias.py` |
| Manager and filesystem/process recovery tests (current APIs) | `quest_test/test_manager.py`, `quest_test/test_persistence.py`, `quest_test/test_process_recovery.py`, `quest_test/test_integration.py` under `quest_test/` |

Start by asking the author which bounded next phase they want to work through. Do not reimplement completed History work or begin the whole manager/core redesign solely from this handoff.

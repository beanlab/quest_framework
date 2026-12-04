# History pruning
# - cutting out nested steps
# - but how do we know which external events "belonged" to a given step
# - several external events may come in for one task while the other performs a step
# - can an external event be associated with a task?
# - the external event IS associated with a resource
# - all resources are created in a task; are all associations with a resource unique to that task?
#  - they ARE associated with that task and all sub-tasks.
#  - but that means that a resource can be created in the top task and passed to two sub-tasks
#  - then one task can interact with the resource and external events while the other performs sub-steps
# - so...we'd have to know which later task was affected by the external event
#
#  E    A
#  .    S
#  1    |    # We don't want to miss replaying this event, even though it falls between the step records
#  .    S
#  .  ->1
#
#  E    A
#  .    S
#  1    |    # This event is safe to skip because the event resource is scoped to the step
#  .  ->1
#  .    S
#
# If a resource was created and destroyed within a step, all events associated with that resource can be skipped.
# If a resource was created outside a step, actions on that resource should be preserved.
# If the author puts "side effect" work on a resource inside a step, that's a problem.
# Principle: all resources, associated events, and substeps that happen in a step will be entirely skipped.
#            Never have side effects that are not entirely scoped to the step.
#
# Completed steps skip their internal work on replay.
# Resources and external events may be pruned only when their effects are
# entirely scoped to that step; chronological overlap alone is insufficient.
#
# To prune correctly, I need to process the sequence like a tree
# Each task and step is a separate branch. We can track these conceptual branches using record id prefix.
# I need to look for resources that are open in each branch and match the relevant events.
#
# We prune when history is loaded rather than after every completed step.
# Most workflows complete without interruption, so maintaining a compacted
# history throughout execution adds unnecessary work.
#
# A completed step may retain its start and interior records until reopening.
# Startup pruning removes those records before replay, keeping only the 'end' record.
# Already-pruned steps have only the 'end' record remaining, which record is left untouched.
#
# Deletions are submitted in one atomic history mutation. If pruning fails,
# loading must stop; a fresh load can retry from the committed history.

"""Prune skipped step interiors on load using ownership, not time overlap.

Index matched step boundaries and resource operations by unique creation ID.
A lifetime is obsolete only if its creation belongs to a completed step and
both creation and removal lie inside that proven boundary. End-only witnesses
supply no interval. Union obsolete lifetimes across all selected scopes first.

For each external invocation, group interactions by caller task ancestry. Keep
continuing-only (or empty) groups; delete obsolete-only invocation subtrees and
their submissions; reject mixed groups as workflow-authoring errors before any
mutation. The shared external dispatcher is never treated as an invocation.

Finally remove owned step interiors and obsolete resource operations, retaining
outer completed-step end witnesses (nested witnesses are skipped interiors). Independent
siblings and outside-owned resources survive even when chronologically interleaved.
Commit all deletions in one atomic ledger mutation.
"""

from .ledger import Ledger
from .record_types import (
    ACTION_ADD, ACTION_INVOKE, ACTION_INVOKE_EXTERNAL, ACTION_REMOVE,
    EXTERNAL_INVOKE, STATE_GET, STATE_REMOVE, STATE_SET, STEP_END, STEP_START,
)


RESOURCE_OPERATIONS = {
    ACTION_ADD, ACTION_INVOKE, ACTION_INVOKE_EXTERNAL, ACTION_REMOVE,
    STATE_GET, STATE_REMOVE, STATE_SET,
}


def _ancestors(identifier):
    """Yield component-aware ancestors, including the ID itself."""
    while True:
        yield identifier
        identifier, separator, _ = identifier.rpartition('.')
        if not separator:
            return

async def prune(ledger: Ledger):
    records = await ledger.get_records()
    starts, scopes, lifetimes = {}, {}, {}
    submissions = set()
    for index, stored in enumerate(records):
        record = stored.value
        kind, entry_id = record['entry_type'], record['entry_id']
        if kind == STEP_START:
            starts[entry_id] = index
        elif kind == STEP_END and entry_id in starts:
            scopes[entry_id] = (starts[entry_id], index)
        elif kind == EXTERNAL_INVOKE:
            # Submission IDs identify invocation tasks, never resources.
            submissions.add(entry_id)
        if kind in RESOURCE_OPERATIONS:
            lifetimes.setdefault(entry_id, []).append((index, record))

    # Compute the union before classifying invocations: one invocation can
    # depend on several nested or adjacent scopes that all disappear this pass.
    obsolete = set()
    for resource_id, operations in lifetimes.items():
        first_index, first = operations[0]
        last_index, last = operations[-1]
        if first['entry_type'] not in (ACTION_ADD, STATE_SET):
            continue
        if last['entry_type'] not in (ACTION_REMOVE, STATE_REMOVE):
            continue
        for ancestor in _ancestors(resource_id):
            if ancestor in scopes:
                start, end = scopes[ancestor]
                if start < first_index <= last_index < end:
                    obsolete.add(resource_id)
                    break

    # Group by the concrete invocation, not the shared .external dispatcher.
    # Walking caller ancestors includes managed children and nested step work.
    dependencies = {invocation: set() for invocation in submissions}
    for resource_id, operations in lifetimes.items():
        for _, record in operations:
            for ancestor in _ancestors(record['task_id']):
                if ancestor in dependencies:
                    dependencies[ancestor].add(resource_id)

    removed_invocations = set()
    for invocation, resources in dependencies.items():
        old = resources & obsolete
        continuing = resources - obsolete
        if old and continuing:
            raise ValueError(
                f'Workflow-authoring error: external invocation {invocation!r} '
                f'and its descendants interact with both obsolete resources '
                f'{sorted(old)!r} and continuing resources {sorted(continuing)!r}. '
                'Keep external invocation effects wholly within a skipped step '
                'or wholly on resources that replay reconstructs.'
            )
        if old:
            removed_invocations.add(invocation)

    to_delete = []
    for index, stored in enumerate(records):
        record = stored.value
        kind, entry_id = record['entry_type'], record['entry_id']
        remove = any(a in removed_invocations for a in _ancestors(record['task_id']))
        remove |= kind == EXTERNAL_INVOKE and entry_id in removed_invocations
        if kind in RESOURCE_OPERATIONS:
            remove |= entry_id in obsolete
        else:
            # Ownership plus a proven boundary, never chronological overlap
            # alone. A selected step keeps its own end witness; a nested end
            # inside a skipped ancestor is interior work, not a replay boundary.
            remove |= any(
                ancestor in scopes and scopes[ancestor][0] <= index < scopes[ancestor][1]
                and (kind != STEP_END or ancestor != entry_id)
                for ancestor in _ancestors(entry_id)
            )
        if remove:
            to_delete.append(stored)

    # Validation above is read-only; there is exactly one atomic mutation.
    await ledger.remove_records(tuple(to_delete))

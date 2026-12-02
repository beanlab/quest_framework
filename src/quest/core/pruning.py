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

from .ledger import Ledger
from .record_types import ACTION_REMOVE, EXTERNAL_INVOKE, STATE_REMOVE, STEP_END, STEP_START


# TODO - right now this algorithm is O(len(records)^2)
# There is probably a more efficient way to do this using a grouping strategy, maybe a trie

def _belongs_to_step(entry_id: str, step_id: str) -> bool:
    """Match an ID component or a descendant component, not a textual prefix."""
    return entry_id == step_id or entry_id.startswith(step_id + '.')


async def prune(ledger: Ledger):
    records = await ledger.get_records()
    to_delete = {}

    # Work from a stable snapshot and search each boundary independently. A
    # shared reverse iterator can skip older completed steps when a boundary is
    # missing (as it is for legacy, already-pruned replay witnesses).
    for end_index in range(len(records) - 1, -1, -1):
        end = records[end_index].value
        if end['entry_type'] != STEP_END:
            continue

        step_id = end['entry_id']
        start_index = next((
            index for index in range(end_index - 1, -1, -1)
            if records[index].value['entry_type'] == STEP_START
               and records[index].value['entry_id'] == step_id
        ), None)
        # An end without a start is already a completed replay witness. Never
        # infer its extent from older records or remove it.
        if start_index is None:
            continue

        end_of_life_resources = set()
        for stored in reversed(records[start_index + 1:end_index]):
            record = stored.value
            if _belongs_to_step(record['entry_id'], step_id):
                if record['entry_type'] in (STATE_REMOVE, ACTION_REMOVE):
                    end_of_life_resources.add(record['entry_id'])
                to_delete[stored.key] = stored

            if (record['entry_type'] == EXTERNAL_INVOKE
                    and record['entry_id'] in end_of_life_resources):
                to_delete[stored.key] = stored

        # Remove the matching opening boundary; retain the end as the replay
        # witness. Component-aware matching avoids pruning e.g. foo_bar as foo.
        to_delete[records[start_index].key] = records[start_index]

    await ledger.remove_records(tuple(to_delete.values()))

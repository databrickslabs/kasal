"""The sequence number of each crew of a flow: its position in the RUN order.

A crew's sequence is what a resume asks with. A HITL gate records the sequence
of the crew that finished before it, and the approval resumes from
``sequence + 1``; a crash resume restarts at the first crew that did not
complete. Both assume that every crew numbered below the resume point has run.

That only holds when the numbers follow the execution graph. They used to
follow the flow config — starting points in list order, then listeners in list
order — and a config that lists a listener before the crew it listens to (the
example ``flow_ucmv_plus_validation.json`` lists the Validator before the
Generator) numbered the Validator 2 and the Generator 3. After the gate behind
the Generator, "resume from 3" skipped the Validator as already done and ran
the Generator again; the flow ended on the skip placeholder.

So the numbers are a topological order of the graph the builder wires: an edge
runs from the crew that owns a task to every listener whose
``listen_to_task_ids`` names that task. Ties are broken by build order
(starting points first, then listeners, each in list order), so a config
already listed in run order keeps exactly the numbers it always had. A cycle in
a malformed config cannot be ordered; its crews take the remaining numbers in
build order instead of hanging the build.
"""

import heapq
from typing import Dict, List, Optional, Sequence, Set

#: One builder tuple (a starting point or a listener), read by position only.
CrewEntry = Sequence[object]


def _ids(value: object) -> List[str]:
    """The task ids a tuple slot holds, as text; nothing for anything else."""
    return [str(item) for item in value] if isinstance(value, (list, tuple)) else []


def assign_crew_sequences(
    starting_points: Optional[Sequence[CrewEntry]],
    listener_crews: Optional[Sequence[CrewEntry]],
) -> List[int]:
    """Each crew's 1-based sequence, in execution-graph order.

    The result is aligned with ``starting_points + listener_crews``: entry ``i``
    is the sequence of the ``i``-th crew in build order. Use
    :func:`sequences_by_method` for a lookup by method name.

    Args:
        starting_points: The builder's starting-point tuples,
            ``(method_name, task_ids, tasks, db_crew_name, crew_data)``.
        listener_crews: The builder's listener tuples, ``(method_name, crew_id,
            task_ids, tasks, db_crew_name, listen_to_task_ids, condition_type,
            crew_data)``.

    Every entry gets a number, including a listener the builder later skips
    (no tasks, no listen target), so the numbering does not depend on which
    crews turn out to be buildable.
    """
    methods: List[str] = []
    owned: List[List[str]] = []
    listens: List[List[str]] = []
    for entry in starting_points or []:
        methods.append(str(entry[0]))
        owned.append(_ids(entry[1]))
        listens.append([])
    for entry in listener_crews or []:
        methods.append(str(entry[0]))
        owned.append(_ids(entry[2]))
        listens.append(_ids(entry[5]))

    owner_of_task: Dict[str, int] = {}
    for index, task_ids in enumerate(owned):
        for task_id in task_ids:
            owner_of_task.setdefault(task_id, index)

    upstream: List[Set[int]] = []
    for index, listen_to in enumerate(listens):
        parents = {owner_of_task[t] for t in listen_to if t in owner_of_task}
        parents.discard(index)
        upstream.append(parents)

    downstream: List[List[int]] = [[] for _ in methods]
    for index, parents in enumerate(upstream):
        for parent in parents:
            downstream[parent].append(index)

    waiting = [len(parents) for parents in upstream]
    ready = [index for index, count in enumerate(waiting) if count == 0]
    heapq.heapify(ready)
    order: List[int] = []
    while ready:
        index = heapq.heappop(ready)
        order.append(index)
        for child in downstream[index]:
            waiting[child] -= 1
            if waiting[child] == 0:
                heapq.heappush(ready, child)

    placed = set(order)
    order.extend(index for index in range(len(methods)) if index not in placed)

    sequences = [0] * len(methods)
    for position, index in enumerate(order, start=1):
        sequences[index] = position
    return sequences


def sequences_by_method(
    starting_points: Optional[Sequence[CrewEntry]],
    listener_crews: Optional[Sequence[CrewEntry]],
) -> Dict[str, int]:
    """``{method_name: sequence}`` for the builder, which asks by method name."""
    entries = list(starting_points or []) + list(listener_crews or [])
    sequences = assign_crew_sequences(starting_points, listener_crews)
    return {str(entry[0]): seq for entry, seq in zip(entries, sequences, strict=True)}

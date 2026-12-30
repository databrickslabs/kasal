# Flows

What a Kasal flow is, how one is authored, how it is compiled and executed, and how state, routing, checkpoints and conversations work — end to end, from the canvas to the database.

- [What a flow is](#what-a-flow-is)
- [The pieces on the canvas](#the-pieces-on-the-canvas)
- [How a flow is stored](#how-a-flow-is-stored)
- [The execution path](#the-execution-path)
- [Compiling a flow into a class](#compiling-a-flow-into-a-class)
- [The flow runtime](#the-flow-runtime)
- [Flow state](#flow-state)
- [Routing](#routing)
- [Crews inside a flow](#crews-inside-a-flow)
- [Checkpoints and resume](#checkpoints-and-resume)
- [Human approval gates](#human-approval-gates)
- [Conversations across turns](#conversations-across-turns)
- [What a turn asks for](#what-a-turn-asks-for)
- [Results and the chat surface](#results-and-the-chat-surface)
- [Running a flow from chat](#running-a-flow-from-chat)
- [Debugging a flow](#debugging-a-flow)
- [Limits and known gaps](#limits-and-known-gaps)

## What a flow is

A **crew** is a set of agents working through an ordered list of tasks. It runs
start to finish and produces one output. That is enough for "research this
topic and write it up", and not enough for anything with a decision in it.

A **flow** orchestrates crews. It is a graph: crews are the nodes, and the edges
say what waits for what — including edges that fire only when a condition holds.
Between the crews sits a shared **state**, which one crew writes and a later
condition reads. So a flow can do the things a single crew cannot:

- run crew B only when crew A found something,
- run crews B and C in parallel and wait for both,
- pause for a human to approve before continuing,
- resume from the middle after a crash instead of re-running everything,
- hold a multi-turn conversation, carrying what it learned between turns.

Flows are one of Kasal's three execution paths. The other two are **Chat**
(a single agent, in-process, for sub-second answers) and **Agent Builder**
(one crew, in a subprocess). A flow's `execution_type` on the wire is `"flow"`.
For how the three relate, see `src/backend/src/services/execution/CLAUDE.md`.

## The pieces on the canvas

A flow is authored in the Flow Builder — the canvas you get from the Flow mode
in the tab bar. It has four kinds of element.

**Crew nodes.** Each is a reference to a saved crew, drawn with its tasks
listed. `nodeTypes` in `FlowCanvas.tsx` also registers `agentNode`, `taskNode`
and `managerNode` so a crew canvas loaded into the same component still renders,
but a flow is built from `crewNode`s.

**Edges.** An edge from crew A to crew B is configured in the edge dialog
(`EdgeConfigDialog.tsx`) and carries:

| Field | Meaning |
|---|---|
| `listenToTaskIds` | Which of the SOURCE crew's tasks must finish first |
| `targetTaskIds` | Which of the TARGET crew's tasks this edge runs |
| `logicType` | `NONE`, `AND`, `OR`, or `ROUTER` |
| `routerCondition` | For a `ROUTER` edge: the expression that selects this route |
| `routerConfig.stateMappings` | Maps a source task's output field to a state variable |
| `checkpoint` | Save a resumable checkpoint after this step |
| `hitl` | Pause here for human approval (requires `checkpoint`) |

An edge with no incoming edges to its source makes that source a **starting
point**. An edge with `logicType: 'AND'` makes the target wait for every named
predecessor; `OR` fires on the first.

**Router edges.** `logicType: 'ROUTER'` turns the source into a decision point.
Several router edges leaving one node form one router with several **routes**,
each with its own condition.

**Conditions.** Written against flow state, in the shape the condition builder
generates:

```python
state.get("has_results", "") == True
state.region == "DACH" and state.count > 1
```

## How a flow is stored

The `flows` table (`src/models/flow.py`) holds:

| Column | Contents |
|---|---|
| `id`, `name`, `crew_id` | Identity, and the crew the flow was built from |
| `nodes`, `edges` | The canvas, as ReactFlow JSON |
| `flow_config` | The compiled description the backend executes |
| `group_id`, `created_by_email` | Tenant isolation and audit |

`flow_config` is not a copy of the canvas — it is a *derivation* of it, produced
by `buildFlowConfiguration(nodes, edges, name, declaredState)` in
`frontend/src/utils/flowConfigBuilder.ts`:

```json
{
  "listeners":      [ { "crewId": "...", "listenToTaskIds": [...], "tasks": [...], "conditionType": "AND" } ],
  "startingPoints": [ { "crewId": "...", "taskId": "...", "isStartPoint": true } ],
  "routers":        [ { "name": "router_crew_1", "listenToCrewId": "...",
                        "routes": {"found": [...], "empty": [...]},
                        "routeConditions": {"found": "state.get(\"has_results\") == True"},
                        "stateMappings": [...] } ],
  "actions":        [ ... ],
  "state":          { "enabled": true, "type": "structured", "model": {...} },
  "persistence":    { "enabled": true, "level": "flow" }
}
```

**The same builder runs on save, on update, and before every run.** That is
deliberate: a saved config is only as current as the last save, and a flow whose
router condition was added afterwards would otherwise reach the backend with no
routers at all — and only its starting crew would run. Rebuilding on every path
is what stops the Flow Builder and chat from executing the same flow
differently.

## The execution path

```text
POST /executions  (execution_type: "flow")
  └─ ExecutionService.create_execution           schemas/execution.py → execution config
      └─ KasalExecutionService.run_flow_execution  kasal_flow_runs.py: loads the flow, adds flow_id / group context
          └─ run_flow_in_process                   flow_execution_runner.py
              └─ ProcessFlowExecutor.run_flow_isolated
                  └─ mp.get_context("spawn").Process(...)     ← a NEW OS process
                      └─ BackendFlow.kickoff_async            backend_flow.py
                          └─ FlowBuilder._create_dynamic_flow  builds the class
                              └─ BackendFlow._plan_turn        what this turn produces
                                  └─ Flow.kickoff_async        runtime/flow.py
```

**Every flow run is a spawned subprocess.** This is the single most important
fact about the architecture, and most of the design follows from it:

- Nothing in memory survives the run. Continuity between runs lives in the
  database, never in an object.
- The subprocess re-imports the world. A module split that passes in-process
  tests can still break the spawned interpreter, which is why
  `services/execution/CLAUDE.md` warns against drive-by refactors of modules the
  subprocess imports.
- Configuration is passed as a serializable dict. A field that is not copied
  into it does not exist inside the run — several bugs have been exactly this.

## Compiling a flow into a class

`FlowBuilder._create_dynamic_flow` (`modules/flow_builder.py`) turns
`flow_config` into a real Python class, built with `type()` so the decorators
are processed at class creation. Methods are generated in three families:

| Config element | Generated method | Decorator |
|---|---|---|
| `startingPoints[i]` | `starting_point_<i>` | `@start()` |
| `listeners[i]` | `listener_<i>` | `@listen(<predecessor>)` |
| `routers[i]` | `router_<name>_<i>` | `@router(<listenTo>)` |
| each route of a router | `route_<router>_<route>_<i>` | `@listen("<route name>")` |

Three processors do the work of turning config into method inputs —
`FlowProcessorManager.process_starting_points`, `.process_listeners`,
`.process_routers`, implemented in the `modules/flow_processing/` package
(`starting_points.py`, `listeners.py`, `routers.py`, over the shared
`task_build.py` and `canvas.py`) — and `FlowMethodFactory` builds the callables
(`modules/flow_methods.py`).

The method **names are the contract** between frontend and backend: the
frontend emits `listenTo: "starting_point_0"` or `"listener_2"`, and the backend
must generate exactly those names or the graph silently has no edges.

The generated class also gets:

- `__init__`, which applies `state.initialValues` if any,
- `initial_state`, when the flow declares a state schema,
- the `@persist` decorator, when persistence is enabled.

## The flow runtime

`services/flow_builder/runtime/flow.py` is Kasal's own implementation of the
flow DSL — first-party code, not a dependency.

**Decorators.** `@start()` marks an entry point. `@listen(x)` fires when `x`
completes. `@router(x)` fires like a listener but its RETURN VALUE is a route
name, which fires any listener waiting on that name. `and_()` / `or_()` combine
triggers.

**Registration.** `Flow.__init_subclass__` walks the class at definition time
and records `_start_methods`, `_listeners` (name → trigger) and `_routers`.

**Execution.** `kickoff_async(inputs)`:

1. resets per-turn bookkeeping if this instance has already run,
2. adopts `inputs["id"]` as the state id and restores that checkpoint,
3. merges the remaining inputs into state,
4. emits `FlowStartedEvent`,
5. runs every `@start()` method concurrently with `asyncio.gather`,
6. after each method: appends to `_method_outputs`, marks it complete, saves a
   checkpoint, then fires the listeners waiting on it (and, for a router, on its
   returned route name),
7. emits `FlowFinishedEvent` and returns the last output.

`FlowStartedEvent` and `FlowFinishedEvent` open and close the outermost
causality scope on the event bus, which is what makes the crew runs a flow
drives appear as children of the flow in the trace rather than as separate
roots.

**AND vs OR.** `_fire_listeners` tracks partial progress per listener in
`_and_progress`; an `AND` listener runs only once every named predecessor has
signalled.

**Narrowing.** `narrow_to(targets)` limits a run to `_required` — the targets
plus their ancestors, walked from the listener triggers by `required_for`, with
every router kept regardless (a trigger name that is not a method is a ROUTE
name, and dropping a router would remove the branch its target sits behind).
Nothing outside the set fires. An empty `_required` means "run everything",
which is every run that did not ask for an outcome, so the default behaviour is
unchanged. See [What a turn asks for](#what-a-turn-asks-for).

## Flow state

State is the shared scratchpad every node reads and writes. It comes in two
forms.

**Untyped (the default).** A plain dict with an auto-generated `id`. Accepts any
key. This is what a flow that declares no schema runs on.

**Typed.** When `flow_config.state.model` declares a schema, the builder
compiles it into a real class (`conversation/state_model.py`) and installs it as
`initial_state`. A typed state has a closed set of fields, so an input naming a
field it does not have RAISES at kickoff instead of vanishing:

```text
Flow state has no field(s) ['topci']. This state accepts: ['has_results', 'id', 'topic'].
```

That error is the point. On an untyped dict the misspelled value lands under the
typo, the condition reading the correct name sees nothing, the flow takes the
other branch, and the run reports success.

**The generated state answers to dict access** — `state.get("x")`, `state["x"]`,
`"x" in state` — as well as attribute access. Every condition ever authored uses
the dict form, so a state that answered only to attributes would break every
existing flow.

**Channels and reducers.** Each declared field is a channel, and may name a
merge policy (`conversation/channels.py`):

| Reducer | Merge rule |
|---|---|
| `replace` | Newest value wins. The default |
| `append` | Concatenates onto a list |
| `merge` | Shallow dict merge |
| `add` | Numeric sum |

`merge()` applies reducers; `update()` seeds a value without them. Writes the
flow makes to its own state at runtime — `previous_output`, a state operation's
output variable — are allowed even though nothing declares them; only INPUTS are
checked against the schema.

For the full treatment see [Conversational flow state](./conversational-flow-state.md).

## Routing

A router is where a flow makes a decision. When its trigger completes:

1. **The eval context is built.** State goes in as `state`. Then the previous
   crew's output is parsed — a bare JSON object, a fenced block, or a JSON array
   — and merged into `state`, so a crew that emits
   `{"has_results": true, "count": 6}` makes both readable.
2. **Values are coerced.** `"true"` becomes `True`, `"6"` becomes `6`, so a
   condition comparing to `True` or to a number behaves as written.
3. **Every route's condition is evaluated**, and ALL that hold are taken. A
   result containing both politics and sports runs both branches. Returning on
   the first match meant the loser was decided by declaration order — silently.
4. **The matching route names are returned** — one name, or a list of them —
   which fires the `@listen("<route>")` method holding each route's crews. The
   branches run concurrently.

   A router says which crew it waits for by `listenToCrewId`, and the backend
   resolves that against the methods it generated. It used to be sent as a
   METHOD NAME, which meant the frontend predicting a name only the backend
   knows: it predicted by array position while methods are named per crew, so a
   crew with two incoming edges shifted every later index and the router waited
   on a method that was never created.
5. **If nothing matches**, a route named `default` is taken if one exists;
   otherwise the flow stops there, and the router logs one consolidated error
   naming each route, its condition, what it evaluated to, and the state paths
   that WERE addressable.

A field is resolved by `ConditionState` (`modules/flow_conditions.py`): the exact
top-level key first, then an explicit path (`classification.category`,
`articles[].category`), then a bounded search for a uniquely-named leaf. Values
gathered across a list compare as *any element matches*, which is what lets a
condition ask "does any article have category politics". String comparison folds
case, because the label is one the model chose.

Conditions are evaluated by `safe_eval`, an AST evaluator — not `eval`. The
context is assembled by `build_eval_context` (`modules/flow_eval_context.py`).

> `FlowStateManager.evaluate_condition` raises `ConditionEvaluationError` rather
> than returning `False` for a condition that cannot be evaluated at all, and
> that is the right policy — but the ROUTER path does not use it. It is imported
> and never called. The router catches an evaluation error per route and
> continues, so a broken condition still reads as "no" rather than "unanswered";
> what it no longer does is stay quiet about it.

`stateMappings` on a router edge are the declarative alternative to JSON
parsing: they map a named output field of a source task onto a state variable.

## Crews inside a flow

Each generated method that owns crews builds a `Crew` from its task list and
kicks it off. Several things happen around that:

- **Inputs.** `crew_inputs_from_state(flow)` (`modules/flow_crew_run.py`) passes the flow's state as the
  crew's kickoff inputs, minus `id`. This is what makes `{topic}` in a task
  description resolve. Without it a crew interpolated nothing and executed its
  template literally.
- **Earlier output.** A crew's task descriptions end with what the crews before
  it produced (`modules/handoff_context.py`). After an AND join that is every
  branch, labelled "(1 of 2)" and so on. The text is whole when it fits the
  task's model: earlier output may take 60% of its input. When it does not fit,
  the branches share the room and each shortened one says so, with its full
  size. An output that the task's own tool already holds is replaced by a
  pointer to that tool input.
- **Agents and tools.** Task and agent configs are adapted
  (`task_adapter.py`, `agent_adapter.py`), tools built by the tool factory, and
  duplicate tools between agent and task de-duplicated.
- **Memory.** `configure_flow_crew_memory` and `attach_memory_seams` wire the
  crew's memory scope and label.
- **Model limits.** `get_model_context_limits` resolves context window and max
  output for the agent's model.
- **MCP.** `FlowConfigManager` collects the MCP servers the flow's tasks need.
- **Callbacks.** `create_execution_callbacks` attaches the trace and event
  callbacks so the crew's steps land in the execution trace.

## Checkpoints and resume

**Turning it on.** Persistence is enabled when any edge carries
`checkpoint: true`; the builder then sets `flow_config.persistence.enabled` and
applies `@persist`.

**Where it goes.** `KasalFlowPersistence` writes to Kasal's own database rather
than a stray SQLite file, so checkpoints survive restarts and work on Lakebase.
Because the persistence API is synchronous and runs inside the flow's event
loop, each database call is run on a short-lived dedicated thread and loop.

**The table.** `flow_states` is append-only: one row per completed method,
holding `flow_uuid`, `method_name`, `state_json`, `group_id` and `created_at`.
The newest row for a `flow_uuid` is the current checkpoint, and every read is
scoped to the running group.

**The history is readable.** `get_history` (`repositories/flow_state_repository.py`)
returns a lineage as a timeline — oldest first, bounded, and group-scoped like
every other read here. There is no fork: reading one checkpoint by row id and
copying it into a new lineage was designed and not built, so a thread can be
inspected but not branched.

**Both halves are on the trace.** A restored crew emits
``crew_checkpoint_restored``; a checkpoint WRITE emits ``flow_checkpoint_saved``,
carrying the method, the lineage id, and — when the write failed — the reason.
Failures are traced precisely because they do not fail the run: the answer still
comes back, so without a row the flow silently loses its memory and every later
turn starts from scratch. A flow with no persistence attached emits nothing
rather than claiming a checkpoint it never wrote.

**Two kinds of checkpoint.** The state snapshots above are one; the other is the
**execution checkpoint record** in `services/execution/checkpointing/`, a shared
contract for crews and flows that records what completed and what it produced.
For a flow, a "unit" is a crew.

**Resuming.** A run can resume by state (`resume_from_flow_uuid`) or from an
earlier execution (`resume_from_execution_id`, optionally
`resume_from_crew_sequence`). Crews before the resume point are replaced by stub
methods that return their recorded output.

**Editing a crew invalidates its checkpoint.** `checkpoint_identity.py` hashes
everything about a crew that can change its output — its tasks, its agents'
roles and goals, and the model — computed from the same runtime objects at
record time and at resume time. If a crew has been edited since, its stored
output is refused and the crew re-runs. Without that check, editing a crew was
silently ignored on resume.

Resume reads only the written checkpoint. It used to fall back to reconstructing
from `execution_trace` rows; that was removed, because traces are telemetry —
retention-pruned and reshapeable — so a crew whose trace had aged out looked
like it never ran, and the resume produced a plausible run built on gaps.

For more, see [Checkpointing and resume](./CHECKPOINTING.md).

## Human approval gates

An edge with `hitl` configured generates a gate method that listens to the
previous crew and then:

1. creates an `HITLApproval` record,
2. sets the execution status to `WAITING_FOR_APPROVAL`,
3. sends webhook notifications,
4. raises `FlowPausedForApprovalException`.

That exception derives from `BaseException`, not `Exception`, so ordinary
error handling does not swallow it — it is a controlled pause, not a failure.
The run resumes from the checkpoint once a decision is recorded, which is why a
gate requires `checkpoint: true` on the edge. The resumed part of the flow (or,
on a retry, the re-run crew) uses the access token of the person who answered
the gate, when their request carries one.

The resume reuses the paused run's execution id, and the status reads
`WAITING_FOR_APPROVAL` a few seconds before the paused run's server side has
released its run slot (it still drains the run's events and logs). An approval
in that window — the SDK approves as soon as it sees the status, a quick user
can too — does not fail any more: the relaunch takes the slot over, waiting up
to two minutes for the paused run to release it, so only one process ever runs
under the id. A checkpoint resume is a new execution and takes no one's slot.

## Conversations across turns

By default a flow answers one request and forgets. A flow whose state block
carries `conversational: true` instead answers a **turn**:

- its state is built on `ConversationState`, which adds `messages` (with an
  `append` reducer), `last_user_message`, `last_intent` and `session_ready`,
- its checkpoint lineage is derived from the conversation —
  `uuid5(group:session:flow)` — so every message in a chat session addresses the
  same state,
- each turn restores that state, appends the user's line, runs the whole graph,
  records the answer and saves.

Set it in the Flow Builder: **Flow state and conversation** in the right
sidebar. The mechanism is documented in full in
[Conversational flow state](./conversational-flow-state.md).

## What a turn asks for

A conversational flow is asked for different things on different turns. Running
the whole graph every time re-does work the conversation already has and
produces artefacts nobody asked for, so a turn first decides what it must
PRODUCE. That decision is called an **outcome**, and it is not routing:

| | Condition router | Outcome |
|---|---|---|
| Question | "Given what the flow computed, which branch is valid?" | "Given what the person asked, what must this turn produce?" |
| When | DURING execution, at a node | BEFORE execution, at kickoff |
| Reads | state values — `has_results`, `region` | the turn's text, and what each outcome delivers |
| Fails as | wrong branch on unexpected data | wrong artefact for the question |

A condition router is part of the flow's LOGIC — it would exist even if flows
never held a conversation. An outcome is part of its ENTRY.

**Selection does not belong inside a router.** A flow with no router would get
no selection at all — a linear pipeline has no decision point to hook into — a
router that HAS conditions could never select, and selection is about the whole
graph while a router sees only its own children.

The code is `services/flow_builder/conversation/outcomes.py`, driven from
`BackendFlow._plan_turn`. It only ever runs for a flow whose state declares
`conversational: true` and a turn that carries a user message.

### Outcomes and material

An **outcome** is a crew that produces something a person would ask for. By
default those are the **terminal crews** (`terminal_crews` — the ones nothing
else listens to); when the author has written what crews deliver on the flow's
publish page, those descriptions define the askable set instead. Everything else
is **material**: work that exists to feed an outcome.

Descriptions come from `flow_config.outcomes` — written per FLOW, in
**Flow Builder → publish → what each step delivers** (`PublishFlowOutcomes.tsx`)
— falling back to the crew's task `expected_output`. Per-flow rather than
per-crew on purpose: the same crew delivers something narrower as a step here
than it does published on its own, and reading these from each crew's
publication would mean a flow could only describe itself if every step were
separately published.

### How a turn executes

1. **Select.** `select_outcome` asks the model, over the DB-backed
   `select_flow_outcome` prompt, with the last few messages for context so a
   fragment ("and for Germany?") can still match. Below
   `OUTCOME_CONFIDENCE_THRESHOLD` (0.6), or on any failure — no template, no
   model, an unparseable answer, an outcome the flow does not have — it declines
   and the whole flow runs, exactly as it does for a one-shot.
2. **Narrow.** `Flow.narrow_to(targets)` computes `required = targets ∪
   ancestors(targets)` from the listener triggers (`required_for`), keeping every
   router regardless — a trigger that is not a method is a ROUTE name, and
   dropping a router would remove the branch its target sits behind. A target
   nothing can reach yields an empty set, which means "do not narrow".
3. **Run.** A method outside `required` never fires; `_fire_listeners` skips it.
   Routers route normally inside the set.
4. **Reuse.** Inside `required`, a crew whose output is already in state is not
   re-run (`conversation/reuse.py`). Terminal crews always run — reusing the one
   answering this turn would return the previous turn's answer — and reuse is
   keyed on the same content hash the resume path uses, so an edited crew
   re-runs. `refresh_outputs` on the run config overrides all of it.
5. **Record.** The chosen outcome is written to the `last_outcome` channel, so a
   condition can read it and the trace can show it.

A reused crew emits `crew_checkpoint_restored` rather than a fresh run, so the
timeline shows the whole flow without claiming work that did not happen.

### Answering without running anything

Some turns ask ABOUT what an earlier turn produced — "which frameworks did you
find?". The material is already in state, and re-running a crew to retell it is
slower and worse. So selection has a third answer: `answer_from_state`
(`conversation/retrieval.py`) writes the reply from the material the flow already
holds, in ONE call with no tools and no crew, and the run ends without executing
any part of the graph. Bookkeeping channels (the conversation, the identity
hashes) are excluded from what the model sees; if it cannot answer, the flow runs
as it otherwise would.

### Rules where the two meet

- **Selection chooses targets; routers choose paths.** Neither overrides the
  other.
- **The selected outcome always runs.** Reuse applies to material.
- **A declined selection degrades to today's behaviour**, not to nothing: a
  model outage runs the whole flow, which is slow and correct.
- **Reuse is content-hashed**, so editing a crew mid-conversation is never
  silently ignored.
- **A HITL gate is a plain listener**, so narrowing governs it like any other
  step: a gate on a branch the turn does not need never fires, and a gate
  protecting a crew the turn DOES need cannot be narrowed away from it.

## Results and the chat surface

A flow's final result is unwrapped and then passed through
`wrap_result_with_surface`, the same A2UI composer the chat and Agent Builder
paths use, so a flow's answer renders as a deliverable rather than raw text.
One composer serves chat, Agent Builder, flows and the exported app; a second
one here is how they would drift.

A structured (pydantic) result is serialised with `model_dump_json()` rather
than `str()`, so it reaches the surface as JSON instead of an object repr.

## Running a flow from chat

With **Use existing** selected, a ChatMode prompt can be routed to an
already-published flow instead of generating a new crew. The router matches the
prompt against the publication catalogue; on a match, `buildFlowConfig` assembles
the run:

- `nodes` / `edges` from the saved flow,
- `flow_config` **rebuilt** with `buildFlowConfiguration`, with the flow's saved
  config underneath it for anything the builder does not produce,
- `inputs` resolved from the flow's declared variables — derived from BOTH
  router conditions and `{placeholders}`, since neither alone is complete,
- `session_id` and `user_message`, which is what makes the run a turn.

## Debugging a flow

**The log.** `logs/flow.log` carries the flow logger. It is verbose by design
and shows method creation, router evaluation with the condition and its result,
and each crew kickoff.

**Useful checks:**

```bash
# Which methods were generated, and what listens to what
grep -E "Creating method|Created router|route listener" logs/flow.log | tail -40

# Every router decision with its condition
grep "evaluated to" logs/flow.log | tail -20

# What the run passed into state
grep "to kickoff_async" logs/flow.log | tail -5
```

```sql
-- The state timeline for one flow run or thread
SELECT method_name, created_at, state_json
FROM flow_states WHERE flow_uuid = '<id>' ORDER BY created_at;
```

**Symptoms and their usual causes:**

| Symptom | Where to look |
|---|---|
| Only the first crew ran | Router condition raised or matched nothing, and there is no `default` route |
| A branch was never taken | The value the condition reads never reached state — check the crew's output and `stateMappings` |
| A task ran with `{topic}` unresolved | The input never reached state, or the crew got no inputs |
| Runs in the Flow Builder, not from chat | A config difference between the two paths — both rebuild, so compare the emitted `flow_config` |
| Resume re-ran a crew | Its identity hash changed, i.e. the crew was edited |

## Limits and known gaps

- **Checkpoint reads are scoped to one tenant, exactly.** `flow_states` carries
  a `group_id`, and a read matches it in both directions: a run with a group
  sees only that group's rows, a run without one sees only rows that also carry
  none. A lineage id is not an authorisation to read a lineage. The consequence
  to know about: checkpoints written before the column existed carry NULL and
  are therefore **unreadable from a tenanted run**, so those runs re-run from
  the start rather than resuming.
- **Router conditions see a merged view.** JSON parsed from the previous crew's
  output is merged into the eval context's `state`, which is convenient and
  means a condition can read a value that was never persisted to state.
- **A conversation's history is truncated, not summarised**, at 100 messages.
- **No concurrency guard on a thread.** Two turns at once will interleave writes
  to the same lineage.
- **Several flow modules are over the file-size ceiling** —
  `modules/flow_builder.py` and `modules/flow_methods.py` in particular. Do not
  add to them; extract a sibling module instead, and be careful: they are
  imported by the spawned subprocess.

## Related

- [Conversational flow state](./conversational-flow-state.md): channels, reducers, threads and turns in detail
- [Checkpointing and resume](./CHECKPOINTING.md): the checkpoint record, identity hashing, and what a resume restores
- [Flow routing](./flow-routing.md): router conditions and output schemas from the authoring side
- [Solution architecture](./ARCHITECTURE_GUIDE.md): where flows sit among Kasal's layers
- [Memory](./MEMORY.md): what a crew inside a flow can recall, and from where

Back to the [documentation hub](./README.md).

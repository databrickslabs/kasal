# Harnesses: Kasal and CrewAI

Kasal runs agents on its own runtime. It can also run them on **CrewAI**. The
thing that is swapped is called a **harness**, and this page is what you need to
know about choosing one and about where the two differ.

---

## What a harness is, and is not

A harness supplies four things: the **agent**, the **task**, the **crew**, and
the **loop that drives them**. That is all.

Everything around them is Kasal's, on both harnesses:

| Stays Kasal's | Where |
| --- | --- |
| LLM calls, retries, token accounting, context trimming | `core/llm/transport/` |
| Tools, and the policy around them (approval, replay, failure handling) | `services/tools/`, `kernel/` |
| Memory — recall, writes, labelling, backends | `services/memory/` |
| Guardrails | `services/guardrails/` |
| **Flows**, their state, checkpoints and routing | `services/flow_builder/` |
| Traces, the timeline, MLflow | `services/otel_tracing/` |

Two consequences that surprise people:

* A run on CrewAI still emits `kasal.*` traces, still reads and writes Kasal
  memory, and still uses Kasal's LLM transport. Seeing `kasal` in a log is not
  evidence that the CrewAI harness was ignored.
* **Flows are always Kasal's.** A flow's `@start` / `@listen` graph, its state
  channels and its checkpoints behave identically under either harness — only
  the crews inside the nodes change.

---

## Choosing one

**Configuration → Engines.** One setting, workspace-wide, applying to runs
started after the change.

```text
GET  /api/v1/engine-config/harness      # what is configured, and what is available
PUT  /api/v1/engine-config/harness      # change it
```

There is deliberately **no per-run picker in the UI**. One existed briefly, next
to the model in the chat composer; it was removed because choosing an agent
framework is an operator's decision, not something to put in front of someone
writing a chat message. An API caller may still name a harness on the execution
payload (`CrewConfig.harness` / `FlowConfig.harness`), which is how a scheduled
or externally triggered run could pin one.

### A run's harness is decided once

At creation, and recorded on `execution_history.harness`. From then on it
travels with the run: on the row, in `config["_harness"]` for the spawned
interpreter, and in `KASAL_HARNESS` in that interpreter's environment.

The setting is never re-read mid-run. If it were, a switch landing between
agent-build and task-build would produce a run whose agents are one runtime and
whose later tasks are another, and nothing would report it. A **resume** reads
the harness back from the row rather than from the setting, because a checkpoint
can only be replayed into the runtime that produced it.

---

## Telling which one ran

Three places, in increasing order of detail:

1. **Job History** shows a chip beside the run name — `Kasal` or `CrewAI`.
2. **The API** returns it: `harness` on `GET /executions/{id}`,
   `/executions/{id}/status` and the run list.
3. **The log**, first thing a spawned interpreter prints:

   ```text
   [harness] this interpreter runs on crewai (from the run's payload)
   ```

   The parenthesis names the source — the run's payload, the environment, or the
   default — so a stale environment variable is visible rather than inferred.

---

## Where the two differ

Both harnesses implement the same declared capabilities, with one exception.
The list is in `services/execution/harnesses/binding.py` (`Capability`) and each
binding declares its own, so the difference is a fact of the code rather than a
note in a document.

| Capability | Kasal | CrewAI | Why |
| --- | --- | --- | --- |
| Checkpoint resume | yes | yes | |
| Tool approval (HITL) | yes | yes | |
| Tool replay | yes | yes | |
| Memory context / output sinks | yes | yes | |
| Run deadline | yes | yes | |
| Hierarchical process | yes | yes | |
| Flows | yes | yes | |
| **Agent plan** (`todo`) | yes | **no** | Written for Kasal's executor — one tool call per round, the plan carried in the conversation that executor owns. CrewAI's agent executor plans its own way; given both, one run called `todo` 28 times without writing a single item |
| **Export** | yes | yes | Two different bundles — see below |

### Exporting on either runtime

A crew tuned against CrewAI's executor should deploy onto CrewAI's executor, so
each harness exports its own bundle. Both are self-contained Databricks Apps that
run with Kasal switched off entirely — that is the point of an export.

|  | Kasal bundle | CrewAI bundle |
| --- | --- | --- |
| Agent / Task / Crew | the vendored Kasal runtime | `crewai`, pinned exactly |
| LLM calls, tools, events | Kasal's vendored transport | **the same** |
| Third-party agent framework | none | `crewai==1.15.54` (the platform's pin) |

The second row is the one that matters. A CrewAI bundle ships CrewAI **on top of**
Kasal's transport, not instead of it — the same arrangement the platform runs. If
the exported app called models through CrewAI's own LLM stack it would be an app
nobody has tested, missing the endpoint fixes Kasal's handlers carry, and the
first Databricks 400 would land in a customer's workspace rather than in yours.

Everything that differs between the two bundles is in one file,
`agent_server/runtime_binding.py`, and `agent.py` imports `Agent`, `Task`,
`Crew` and `Process` from it without knowing which it got. The runtime is chosen
at EXPORT time and stamped into that file; there is no switch inside a deployed
app, because a bundle ships one runtime's dependencies.

The export follows the configured harness by default. `POST /export/databricks-app`
takes `runtime` (`"kasal"` or `"crewai"`) to override it — export is a deliberate
act, so an explicit request wins. Asking for a runtime nothing can produce gets a
working Kasal bundle plus a note saying so, in the response metadata and in the
bundle README; it is never a refusal.

### Behavioural differences that are not capabilities

* **The tool-round ceiling.** `MAX_TOOL_ROUNDS` (15, or the agent's `max_iter`)
  lives in Kasal's transport tool loop. Under CrewAI that loop is bypassed —
  `delegate_tool_calls` hands it to CrewAI's executor — so CrewAI's own
  `max_iter` governs instead. The same crew can therefore get a different
  budget depending on the harness. Nothing caps tool calls below that on
  either harness (the Databricks handler used to stop at 8 tool results).
* **A repeated call.** The two harnesses stop a stuck loop differently. Kasal's
  transport stubs a call batch it has just run with the same arguments and
  drops the tools on the third repeat, and the task answers from what it has.
  CrewAI 1.15 (`MAX_REPEATED_TOOL_CALLS`, not configurable) stops an agent that
  makes the same call, with the same arguments and the same result, for the
  fifth time in one execution. Kasal keeps that stop: the task raises
  `ToolExecutionFailedError`, the run ends FAILED, and its error reads "...
  Stopped because it is not making progress." No partial answer is kept. Tools
  that poll a job (Genie, A2A, the MCP follow pairs, Power BI, metric views)
  poll inside one call, so the agent sees one result; a tool whose answer
  changes between calls is never stopped. See `harnesses/crewai/build.py`.
* **A spent clock.** On both harnesses a task whose `max_execution_time` or run
  ceiling runs out ends with its partial answer under a `⚠️ Truncated` banner,
  and the run carries on. On CrewAI the cap is kept off `crewai.Agent`, whose own
  timeout would fail the task or re-run it through `max_retry_limit`; the
  transport's deadline bounds the turn instead (`harnesses/crewai/deadline.py`).
  One difference remains: CrewAI has no `on_budget_exceeded`, so a task that
  sets it to `raise` still degrades there. The kernel's default is `degrade`,
  so only an explicit `raise` behaves differently between the harnesses.
* **Degraded outputs.** A task output that was truncated, or whose every tool
  call failed (`⚠️ Unverified`), is marked `degraded` on both harnesses, and
  memory does not store it.
* **Structured output.** `output_pydantic` / `output_json` pass through to
  CrewAI's own converter rather than Kasal's schema gate. Both produce a typed
  `.pydantic` on the crew output — so router conditions on nested schemas work
  on either — but they differ in what happens when the model returns something
  malformed, and in how many retries that costs.
* **Retries after a failed turn.** Kasal's executor will not replay a turn that
  already ran tools, because their side effects are not idempotent. CrewAI's
  executor has its own retry behaviour.

---

## For developers

### Where the runtime lives

Paths are relative to `src/backend/src/`:

| Piece | Location |
| --- | --- |
| Kasal runtime: `Agent`, `Task`, `Crew`, the executor and the agent plan | `services/execution/runtime/` |
| Harness interface, capability list and selection | `services/execution/harnesses/binding.py`, `harnesses/selection.py` |
| Kasal and CrewAI bindings | `services/execution/harnesses/kasal/`, `harnesses/crewai/` |
| Path-agnostic build logic both subprocess paths share | `services/execution/kernel/` |
| LLM transport and the tool-round loop | `core/llm/transport/` |
| Run event bus | `core/events/` |

The Agent Builder and Flow Builder paths run each build in a spawned subprocess. Two modules keep those subprocesses from harming the server:

- `services/execution/process_tree.py` stops a run by terminating only the process tree this server spawned for it: the `multiprocessing.Process` the executor holds and its descendants. If that handle is gone, it falls back to descendants of this server whose `KASAL_EXECUTION_ID` matches the execution ID exactly. It never scans the whole host.
- `services/execution/blocking_pools.py` runs the long blocking waits (joining the run, reading its event queue) on two dedicated, bounded thread pools, so concurrent builds cannot starve Chat turns on the event loop's default executor, and waits cannot block the event relay a child needs in order to exit.

### The binding interface

The binding is one interface: `HarnessBinding` in
`services/execution/harnesses/binding.py` — `build_agent`, `build_task`,
`build_crew`, `build_llm`, `adapt_tools`, `guardrail`, `process`, `crew_memory`,
`wire_memory`, `event_bridge`, `capabilities`.

Rules worth knowing before changing anything here:

* **Never construct an agent, task or crew directly.** Go through
  `active_harness().build_*`. The kernel is the single place both the crew and
  flow paths construct from, which is what keeps the two harnesses comparable.
* **Do not bridge an event a Kasal subsystem already emits.** LLM calls, tools,
  memory and guardrails reach the bus under both harnesses; bridging CrewAI's
  copies would double every row. `_SOURCED_FROM_KASAL` in
  `harnesses/crewai/events.py` records which those are, and a test cross-checks
  it so a gap reads as an omission rather than a decision.
* **CrewAI's flow events are not flows here.** In CrewAI 1.15 the agent executor
  *is* a `Flow`, so every agent turn emits `FlowStartedEvent`. Those are
  deliberately not bridged: `flow_started` opens the outermost causality scope,
  and bridging them re-rooted every trace after each agent turn.
* **Capabilities are declared, not discovered.** If a harness cannot do
  something, remove it from that binding's set — do not special-case the call
  site. The API and the UI read the same declaration.

Open items are tracked in an internal engineering backlog.

---

## Related

- [Architecture guide](./ARCHITECTURE_GUIDE.md)
- [Code structure guide](./CODE_STRUCTURE_GUIDE.md)
- [Checkpointing](./CHECKPOINTING.md)
- [Flows](./flows.md)

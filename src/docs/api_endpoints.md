# Kasal API endpoints reference

The routes this platform actually serves, grouped by domain.

**This document is a map, not a contract.** The app exposes **430 routes across
52 domains** — more than a hand-written page can carry without going stale, which
is exactly what happened to the previous version of this file (24 of its 63
documented endpoints did not exist, including a `/crews/{id}/kickoff` pair that
was never how a crew ran). The authoritative, always-current reference is the
OpenAPI schema the app generates from its own routers:

```text
GET /api-docs          # Swagger UI
GET /api-openapi.json  # the machine-readable schema
```

Both are served at the domain root (not under `/api/v1`) and only while
`DOCS_ENABLED` is true.

When those two disagree with this page, the schema is right. See
[Keeping this page honest](#keeping-this-page-honest) for the check.

---

## Base URL

```text
https://<your-app>.databricksapps.com/api/v1     # Databricks Apps
http://localhost:8000/api/v1                     # local development
```

Every path below is relative to that prefix.

---

## Table of contents

- [Authentication](#authentication)
- [Crews](#crews)
- [Agents](#agents)
- [Tasks](#tasks)
- [Flows](#flows)
- [Executions](#executions)
- [Execution history](#execution-history)
- [Execution traces](#execution-traces)
- [Tools](#tools)
- [Models](#models)
- [API keys](#api-keys)
- [Schedules](#schedules)
- [Engine configuration](#engine-configuration)
- [Decision model](#decision-model)
- [Other domains](#other-domains)
- [Conventions](#conventions)
- [Rate limiting](#rate-limiting)
- [Keeping this page honest](#keeping-this-page-honest)

---

## Authentication

**There is no login endpoint.** Kasal does not issue its own credentials — no
`/auth/login`, no refresh tokens, no session to establish. Identity arrives on
each request as headers, set by whatever fronts the app.

Which headers are trusted depends on where the app runs:

| Deployment | Trusted headers | Notes |
| --- | --- | --- |
| Databricks Apps | `X-Forwarded-Email`, `X-Forwarded-User`, `X-Forwarded-Access-Token` | Set by the platform proxy. `X-Auth-Request-*` headers are **stripped** by `UntrustedIdentityHeadersMiddleware` before any route sees them, because inside Apps they can only come from the client |
| oauth2-proxy or a local run | `X-Auth-Request-Email`, `X-Auth-Request-User`, `X-Auth-Request-Access-Token`, then `X-Forwarded-*` as the fallback | `X-Auth-Request-*` wins when both are present |

The email identifies the caller; `X-Forwarded-User` is carried but never used as
the email. The access token is used for on-behalf-of calls to Databricks.

Two optional headers select the workspace (teamspace):

| Header | Effect |
| --- | --- |
| `group_id` | Act in a specific teamspace rather than the default one for the email; it must be one of your memberships |
| `X-Group-Domain` | Select the group by email domain |

A plain `Authorization: Bearer <token>` is also accepted as a source of the
access token for Databricks calls, but it does **not** establish identity.

**Requests without an identity are refused.** Every protected route depends on
`get_group_context`, which fails closed:

| Condition | Status |
| --- | --- |
| No trusted identity header | `401` |
| An identity that maps to no workspace (for example a name without `@`) | `401` |
| `group_id` is not one of your workspaces, or cannot be resolved | `403`, with fixed detail text (below) |
| The workspace resolver fails unexpectedly | `503` (retry) |

A `403` from this check never echoes the requested group or the resolver's
reason. Its `detail` is one of two fixed strings: `Access denied: no access to
group` when `group_id` is not one of your workspaces (the frontend matches this
phrase to drop a stale saved workspace), or `Access denied: workspace could not
be resolved` for any other refusal. The reason is logged server-side.

Only public routes such as the health checks skip this dependency.

**Local development.** With `LOCAL_DEV_AUTH=true` (which `run.sh` sets), a
request that carries no identity header runs as `dev@localhost`. The flag is ignored inside Databricks Apps and when
`ENVIRONMENT=production`. If you start `uvicorn` yourself without it, every API
call returns `401` unless you send an identity header:

```bash
curl -H "X-Forwarded-Email: dev@example.com" http://localhost:8000/api/v1/crews
```

Browser `EventSource` streams cannot set headers, so on loopback only (outside
Apps and production, `/sse/` paths only) the SSE routes also accept
`_sse_email` and `_sse_group_id` query parameters. A header identity always wins.

See `src/backend/src/utils/request_identity.py`,
`src/backend/src/dependencies/providers.py` (`get_group_context`) and the
middleware in `src/backend/src/main.py`. For the per-route role checks, see
[authorization boundaries](./SECURITY.md#authorization-boundaries).

---

## Crews

A crew is a saved workflow definition. A saved crew is run by id with
`POST /crews/{crew_id}/run`; a workflow that is not saved (a canvas, a flow) is
run by posting its configuration — see [Executions](#executions).

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/crews` | List crews in the teamspace |
| `POST` | `/crews` | Create a crew |
| `GET` | `/crews/{crew_id}` | Get a crew |
| `PUT` | `/crews/{crew_id}` | Update a crew |
| `DELETE` | `/crews/{crew_id}` | Delete a crew |
| `DELETE` | `/crews` | Delete every crew in the teamspace |
| `POST` | `/crews/{crew_id}/run` | Run a saved crew by id and return its `execution_id` |
| `POST` | `/crews/debug` | Echo a crew payload back with validation detail |
| `GET` | `/crews/{crew_id}/feedback` | Read feedback recorded against a crew |
| `POST` | `/crews/{crew_id}/feedback` | Record feedback |
| `GET` | `/crews/feedback-summary` | Aggregated feedback across crews |
| `GET` | `/crews/{crew_id}/publish` | Where this crew is published |
| `POST` | `/crews/{crew_id}/publish` | Publish (e.g. to chat) |
| `PATCH` | `/crews/{crew_id}/publish` | Change a publication |
| `DELETE` | `/crews/{crew_id}/publish` | Unpublish |

A crew that runs without the canvas (published over MCP or A2A, started by an
event trigger, or resumed) is rebuilt from its saved agents and tasks. Each task
runs on the agent its agent-to-task edge on the canvas comes from, as in a canvas
run; the task's `agent_id` is used only for a task with no edge.

**Release notes:**

- These runs used to read `agent_id` alone, so a task whose `agent_id` had been
  cleared ran on the crew's first agent. Where a task's edge and its `agent_id`
  disagree, the agent on the edge now runs the task. With several agent edges
  into one task, the last one wins, as in a canvas run.
- In the Agent Builder catalog, clicking a crew opens that crew rather than a
  copy of its agents and tasks; **Open as copy** on the card starts a new crew
  from it.
- A crew opened from the catalog is edited live: saving a task or agent form
  changes the saved crew, and any publication of it, at once, without pressing
  Save. Saving it under a new name is refused, because the two crews would share
  their agents and tasks; use **Update catalog** to save it, or **Open as copy**
  to start a new crew.

Export lives on its own router: see [Other domains](#other-domains).

---

## Agents

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/agents` | List agents |
| `POST` | `/agents` | Create an agent |
| `GET` | `/agents/{agent_id}` | Get an agent |
| `PUT` | `/agents/{agent_id}` | Update selected fields |
| `PUT` | `/agents/{agent_id}/full` | Replace the whole agent |
| `DELETE` | `/agents/{agent_id}` | Delete an agent |
| `DELETE` | `/agents` | Delete every agent in the teamspace |

**Configuration fields:** `name`, `role`, `goal`, `backstory`, `tools`
(tool ids), `tool_configs`, `llm`, plus execution limits (`max_iter`,
`max_rpm`, `max_execution_time`, `max_retry_limit`) and `memory`.

---

## Tasks

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/tasks` | List tasks |
| `POST` | `/tasks` | Create a task |
| `GET` | `/tasks/{task_id}` | Get a task |
| `PUT` | `/tasks/{task_id}` | Update selected fields |
| `PUT` | `/tasks/{task_id}/full` | Replace the whole task |
| `DELETE` | `/tasks/{task_id}` | Delete a task |
| `DELETE` | `/tasks` | Delete every task in the teamspace |

**Configuration fields:** `name`, `description`, `expected_output`, `agent_id`,
`context` (ids of tasks whose output feeds this one), `tools`, `tool_configs`,
`output_pydantic` / `output_json` for structured output, `guardrail`,
`human_input`, `async_execution`.

`PUT /tasks/{task_id}` changes only the fields it is sent. A `config` that is
sent replaces the stored one, and the root `output_pydantic`, `output_json`,
`output_file`, `callback` and `guardrail` columns follow it; when none is sent
the stored `config` is kept.
`agent_id: ""` is read as "not provided" and leaves the assignment unchanged.

---

## Flows

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/flows` | List flows |
| `POST` | `/flows` | Create a flow |
| `GET` | `/flows/{flow_id}` | Get a flow |
| `PUT` | `/flows/{flow_id}` | Update a flow |
| `DELETE` | `/flows/{flow_id}` | Delete a flow. Its runs stay in the run history; `?force=true` deletes them too |
| `DELETE` | `/flows` | Delete every flow in the teamspace. Their runs stay in the run history |
| `POST` | `/flows/debug` | Validate a flow payload |
| `GET` | `/flows/{flow_id}/checkpoints` | Checkpoints recorded for this flow |
| `DELETE` | `/flows/{flow_id}/checkpoints/{execution_id}` | Drop one run's checkpoints |
| `GET`/`POST`/`PATCH`/`DELETE` | `/flows/{flow_id}/publish` | Publication, as for crews |

Flow *runs* go through `/executions` like everything else.

---

## Executions

**This is how work is started.** A crew or a flow is executed by POSTing its
configuration. A saved crew can also be started by id, without sending its
configuration: [`POST /crews/{crew_id}/run`](#run-a-saved-crew-by-id). Either
way the run is followed with the endpoints below.

| Method | Endpoint | Description |
| --- | --- | --- |
| `POST` | `/executions` | Start a run (crew or flow) and return its `execution_id` |
| `GET` | `/executions` | List runs as summary rows (`limit` 1–100, default 50; `offset`; `include_payload`) |
| `GET` | `/executions/{execution_id}` | Full record including `result` and `inputs` |
| `GET` | `/executions/{execution_id}/status` | Status only — the polling endpoint |
| `POST` | `/executions/{execution_id}/stop` | Ask a run to stop |
| `POST` | `/executions/{execution_id}/force-stop` | Kill it |
| `POST` | `/executions/{execution_id}/resume` | Resume from a checkpoint |
| `GET` | `/executions/{execution_id}/checkpoints` | Checkpoints for a run |
| `GET` | `/executions/{execution_id}/checkpoints/{unit_key}` | One checkpointed unit |
| `DELETE` | `/executions/{execution_id}/checkpoints` | Drop them |
| `POST` | `/executions/generate-name` | Suggest a run name from the payload |
| `GET` | `/executions/health` | Liveness of the execution subsystem |

**Status values:** `PENDING`, `PREPARING`, `RUNNING`, `COMPLETED`, `FAILED`,
`CANCELLED`, `STOPPED`.

**Who may start a run.** `POST /executions` is open to admins, editors and
operators, for every `execution_type` (`agent`, a chat turn; `crew`; `flow`):
running is what all three roles have. A caller whose role could not be resolved
gets `403` and nothing is created. The other statuses of this route:

| Status | When |
| --- | --- |
| `400`, `422` | A refusal written for the caller: `400` for a `flow_id` that is not a UUID or names no flow of the teamspace, and for a definition the service refuses; `422` for a body that does not validate. The `detail` says what to change |
| `401` | The request carries no identity |
| `403` | The caller has none of the three roles in the selected teamspace |
| `500` | The run could not be created. `detail` is `Failed to create execution <execution_id>; see the server log.` The error's own text (a database or model-resolution error) is logged, not returned; quote the id to whoever operates the server |

**List rows are summaries.** `GET /executions` returns each run without its
`result` and `inputs`: ids, status, timestamps, run name, error, group,
execution type, harness, flow and crew ids, the MLflow and checkpoint fields,
the model, and `result_preview`, the first 280 characters of the serialized
result. Read `GET /executions/{execution_id}` for the full result, or pass
`?include_payload=true` to get full rows in bulk.

**`inputs` is the run's configuration, never its credentials.** The access
token a run uses is not stored with the run and is not returned by these
endpoints. A resumed run uses the token of the request that resumes it.

**Over the concurrent-run limit, a run queues.** Crew and flow runs share one
limit per server process (see [run concurrency limit](#run-concurrency-limit)).
A run started while every slot is in use is still accepted: its status is
`PENDING` with a message such as `Queued: all 16 run slots are in use (position
2). The run starts when a slot frees.` Queued runs start first in, first out,
and switch to `RUNNING` when admitted. `POST /executions/{execution_id}/stop`
on a queued run removes it from the queue, so it never starts. A run's timeout
counts from when its process starts, not from when it was queued.

### Run a saved crew by id

`POST /crews/{crew_id}/run` starts a crew from its saved definition. The server
builds the run configuration from the crew's current agents and tasks and from
its saved settings (process, manager model, reasoning), with the credentials in
the tool configurations decrypted on load. A caller with no canvas (a script,
the headless CLI) sends only the id.

```json
{
  "inputs": {"topic": "sales"},
  "model": "databricks-claude-sonnet-4-5"
}
```

Both keys are optional, and so is the body. Any other key is refused with `422`,
so a misspelt `inputs` cannot start a run without inputs.

- `inputs` fills the `{placeholders}` in the crew's agent and task text.
  Seventeen keys are refused with `400`, because the engine reads them as
  settings of the run and not as values for the text. Someone allowed to run a
  crew is not necessarily allowed to edit it:

  | Group | Keys |
  | --- | --- |
  | Settings saved with the crew, taken from the saved crew | `process`, `manager_llm`, `reasoning_llm`, `reasoning_config` |
  | Engine settings a saved crew does not carry | `tools`, `max_rpm`, `memory_backend_config`, `manager_agent`, `execution_effort`, `resolved_effort`, `reasoning`, `planning`, `planning_llm` |
  | Written by the server itself | `run_name`, `flow_id`, `correlation_id`, `trigger_hops` |

  `kasal validate` refuses the same names under `inputs` before a run starts.
- `model` is the run-level model. It is recorded on the run and used as the
  manager model of a hierarchical crew that saved none. It does not replace the
  model saved on each agent.

The response is the one `POST /executions` returns, with status `200`:

```json
{"execution_id": "…", "status": "RUNNING", "run_name": "…"}
```

The run is recorded against the crew, so a resume rebuilds it from the saved
crew, and it is followed with `GET /executions/{execution_id}/status` like any
other run. `kasal run` starts a crew with this route after importing its JSON
file; see [run Kasal without the UI](./headless-runs.md).

Admins, editors and operators may call it, the same roles as
`POST /executions`. The two differ in what the caller supplies: this run uses
the credentials saved in the crew's tool settings, which an operator cannot
read, while a caller of `POST /executions` sends the whole definition.

A schedule of a saved crew, a trigger event with a `crew` target and a crew
published over MCP or A2A build their run with the same projection
(`services/catalog/crew_run_config.py`), so the crew runs with its saved
settings and whole or not at all there too. What differs is how each answers a
crew that cannot run and inputs that name one of the refused keys:

| Started by | A crew that cannot run as saved | Refused keys in the inputs |
| --- | --- | --- |
| `POST /crews/{crew_id}/run` | `400` | `400` |
| A schedule | The schedule is turned off and one `FAILED` run records the reason; switch it back on once the crew is fixed | Dropped. A schedule made from a canvas run stores that run's settings, and the saved crew's replace them |
| A trigger event | The queue row is dead-lettered with the reason, without retries | The row is dead-lettered naming the keys |
| MCP / A2A | `400` (a client error over MCP JSON-RPC); no run is created | The same `400` |

| Status | When |
| --- | --- |
| `400` | `inputs` names one of the refused keys; the crew has no agent or no task; an agent or task the crew lists no longer exists; or two agents, or two tasks, of the crew share a name |
| `401` | The request carries no identity |
| `403` | The caller's role may not run crews |
| `404` | No crew with that id in the caller's teamspace (a crew of another teamspace reads the same) |
| `422` | `crew_id` is not a UUID, `inputs` is not an object, or the body has a key other than `inputs` and `model` |

There is **no `/executions/{id}/logs`**. Per-step detail is in the traces
(below); process logs are streamed over SSE.

### Starting a crew run

```bash
curl -X POST https://<your-app>.databricksapps.com/api/v1/executions \
  -H "Content-Type: application/json" \
  -H "X-Forwarded-Email: you@example.com" \
  -d '{
        "agents_yaml": {
          "researcher": {
            "role": "Research Analyst",
            "goal": "Find and summarise the relevant material",
            "backstory": "An analyst who checks sources before answering.",
            "tools": []
          }
        },
        "tasks_yaml": {
          "research": {
            "description": "Research the Swiss fintech market.",
            "expected_output": "A short briefing with sources.",
            "agent": "researcher"
          }
        },
        "inputs": {},
        "model": "databricks-llama-4-maverick",
        "execution_type": "crew"
      }'
```

The response carries `execution_id`; poll
`/executions/{execution_id}/status` until it reaches a terminal status, then
read `/executions/{execution_id}` for the result.

To run a **saved** crew, start it by id with
[`POST /crews/{crew_id}/run`](#run-a-saved-crew-by-id); the server builds the
configuration from the saved crew.

To run a **flow**, POST the same endpoint with `execution_type: "flow"` and
either `flow_id` or an inline `nodes` / `edges` definition.

### Letting the decision model choose the model

`"model": "auto"` (on `POST /executions`, in an agent's `llm`, or on
`POST /dispatcher/dispatch`) asks the workspace's decision model to pick one of
its enabled models. The server replaces it before the run starts; if the
decision model is off or unsure, the workspace default model is used. The
response then carries `model_selection`:

```json
{"requested": "auto", "model": "databricks-claude-opus-5-5", "status": "selected"}
```

`status` is `selected` or `fallback`; `model_selection` is `null` (or absent on
dispatch) when the request named a model. `GET /decision-config` returns
`available: true` when Auto can be used in the workspace. See
[Model selection (Auto)](./DECISION_MODEL.md#model-selection-auto).

---

## Execution history

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/executions/history` | Paged run history for the teamspace, as summary rows (`include_payload`) |
| `GET` | `/executions/history/{execution_id}` | One historical run, including `result`, `input`, `agents_yaml` and `tasks_yaml` |
| `DELETE` | `/executions/history/{execution_id}` | Delete one (editors and admins) |
| `DELETE` | `/executions/history` | Delete all history for the selected teamspace (admins, or anyone in their own personal workspace; `400` with no single teamspace selected) |
| `GET` | `/executions/history/all-groups` | Across teamspaces (admin), as summary rows (`include_payload`) |
| `GET` | `/executions/{execution_id}/outputs` | Task outputs recorded for a run |
| `PATCH` | `/executions/{job_id}/result` | Amend a stored result |
| `DELETE` | `/executions/{job_id}` | Delete a run record (editors and admins) |

Like `GET /executions`, the two history list endpoints omit `result`, `input`,
`agents_yaml` and `tasks_yaml` from each row and return `result_preview`
instead. Add `?include_payload=true` for full rows, or read one run from
`GET /executions/history/{execution_id}`.

---

## Execution traces

Per-agent, per-task and per-tool events for a run — what the timeline renders.

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/traces/` | List traces |
| `DELETE` | `/traces/` | Delete every trace in the selected teamspace (same rule as `DELETE /executions/history`) |
| `GET` | `/traces/{trace_id}` | One trace row |
| `DELETE` | `/traces/{trace_id}` | Delete one |
| `GET` | `/traces/job/{job_id}` | Every trace for a run (`limit`, `offset`) |
| `DELETE` | `/traces/job/{job_id}` | Delete them |
| `GET` | `/traces/job/{job_id}/task-states` | Per-task status map |
| `GET` | `/traces/job/{job_id}/crew-node-states` | Per-crew-node status map |
| `GET` | `/traces/execution/{run_id}` | By numeric run id |
| `DELETE` | `/traces/execution/{run_id}` | Delete by numeric run id |

Note the trailing slash on the collection routes.

There is no `POST /traces/`. Runs write their own traces; the API only reads and
deletes them.

---

## Tools

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/tools` | List tools |
| `GET` | `/tools/enabled` | Only the enabled ones |
| `GET` | `/tools/global` | Globally available tools |
| `POST` | `/tools/` | Create a tool |
| `GET` | `/tools/{tool_id}` | Get a tool |
| `PUT` | `/tools/{tool_id}` | Update a tool (a global tool: system admins only) |
| `DELETE` | `/tools/{tool_id}` | Delete a tool (a global tool: system admins only) |
| `PATCH` | `/tools/{tool_id}/toggle-enabled` | Enable / disable — **not** `/enable` or `/disable` |
| `PATCH` | `/tools/{tool_id}/global-availability` | Make available to every teamspace (system admins only) |
| `GET` | `/tools/configurations/all` | Every tool configuration |
| `GET` | `/tools/configurations/{tool_name}` | One tool's configuration |
| `PUT` | `/tools/configurations/{tool_name}` | Update it |

---

## Models

Keyed by **model key** (e.g. `databricks-llama-4-maverick`), not a numeric id.

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/models` | List model configurations |
| `GET` | `/models/enabled` | Only the enabled ones |
| `GET` | `/models/global` | Global model configurations |
| `POST` | `/models` | Create one |
| `GET` | `/models/{model_key}` | Get one |
| `PUT` | `/models/{model_key}` | Update one |
| `DELETE` | `/models/{model_key}` | Delete one |
| `PATCH` | `/models/{model_key}/toggle` | Enable / disable |
| `PATCH` | `/models/global/{model_key}/toggle` | Toggle globally |
| `POST` | `/models/enable-all` | Enable every model |
| `POST` | `/models/disable-all` | Disable every model |

Model rows are one global catalog shared by every workspace, so create, update,
delete, enable-all, disable-all and the global toggle are **system-admin only**
(`403` otherwise). Workspace admins use `PATCH /models/{model_key}/toggle`,
which writes a per-workspace override instead of the shared row.

There is no `/models/test`. Provider reachability is checked through
`/databricks/...` and the connection endpoints.

---

## API keys

Keyed by **name**, not an id — the name *is* the identifier.

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/api-keys` | List keys (values never returned) |
| `POST` | `/api-keys` | Create a key |
| `PUT` | `/api-keys/{api_key_name}` | Update a key's value |
| `DELETE` | `/api-keys/{api_key_name}` | Delete a key |

Values are encrypted at rest, never returned in plain text, and scoped by group.
Commonly set: `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `SERPER_API_KEY`,
`PERPLEXITY_API_KEY`, `DATABRICKS_TOKEN`, `POWERBI_CLIENT_SECRET`.

---

## Schedules

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/schedules` | List schedules |
| `POST` | `/schedules` | Create a schedule |
| `POST` | `/schedules/from-execution` | Turn a past run into a schedule |
| `GET` | `/schedules/{schedule_id}` | Get one |
| `PUT` | `/schedules/{schedule_id}` | Update one |
| `DELETE` | `/schedules/{schedule_id}` | Delete one |
| `POST` | `/schedules/{schedule_id}/toggle` | Activate / pause |
| `GET`/`POST` | `/schedules/jobs` | Databricks job bindings |
| `PUT` | `/schedules/jobs/{job_id}` | Update a job binding |

**Timezone.** A schedule's cron line is read in its `timezone`, an IANA name
such as `Europe/Berlin`. The schedule dialogs send the browser's timezone, so
"every day at 09:00" means 09:00 where the user is: 07:00 UTC in summer and
08:00 UTC in winter for Berlin. `next_run_at` and `last_run_at` stay naive UTC.
A schedule with no timezone (every schedule saved before the field existed, or
one created through the API without it) is read on the server's clock, which is
UTC on Databricks Apps. An unknown timezone name is rejected with a 422.

**What a schedule from a past run runs.** `POST /schedules/from-execution`
schedules what the run was built from, not the run's stored copy, because that
copy is masked (`***REDACTED***` in place of every secret):

- A run of a saved crew stores the crew's `crew_id`. Each scheduled run is
  rebuilt from the crew as it is then, and records that `crew_id`, so
  emit-on-completion rules match it. `agents_yaml`/`tasks_yaml` on the schedule
  are a masked copy for display.
- A run of a saved flow stores the flow's `flow_id` and no nodes, so each run
  loads the saved flow.
- A run with neither (a chat answer, an unsaved canvas) keeps its stored copy.
  If masking removed something from it, the request is refused with a 400 that
  says so.

`PUT /schedules/{schedule_id}` changes only the fields it is sent. A flow
schedule's edit must still send `execution_type: "flow"`.

A scheduled run names no harness, so it takes the configured default — see
below.

---

## Engine configuration

Platform settings, including which agent runtime runs new jobs.

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/engine-config/harness` | The configured harness and what is available |
| `PUT` | `/engine-config/harness` | Change it — applies to runs started afterwards |

A run's harness is decided once, at creation, and recorded on its row; changing
this setting never re-points a run already under way.

The same router also carries the rest of `engine-config` (16 routes) —
`flow_enabled`, OpenTelemetry switches and similar. Creating or changing a row
requires a system admin (`403` otherwise).

### Run concurrency limit

Crew and flow runs share one concurrent-run limit per server process, read from
the engine-config row `engine_name="kasal"`, `config_key="max_concurrent_runs"`.
With no row, or a disabled or non-integer one, the limit is 16. A value above 16
is capped at 16, the size of the thread pools each live run holds a thread in,
and a value below 1 counts as 1. The value is re-read at most every 30 seconds,
so a change applies to runs admitted after that.

| Method | Endpoint | Description |
| --- | --- | --- |
| `POST` | `/engine-config` | Create the row: `engine_name`, `engine_type`, `config_key`, `config_value` (a string), optional `enabled` and `description` |
| `GET` | `/engine-config/engine/kasal/config/max_concurrent_runs` | Read it (`404` when unset) |
| `PATCH` | `/engine-config/engine/kasal/config/max_concurrent_runs/value` | Change the value: `{"config_value": "8"}` |

To set the limit to 8 the first time:

```bash
curl -X POST https://<your-app>.databricksapps.com/api/v1/engine-config \
  -H "Content-Type: application/json" \
  -H "X-Forwarded-Email: admin@example.com" \
  -d '{"engine_name": "kasal", "engine_type": "system", "config_key": "max_concurrent_runs", "config_value": "8"}'
```

For what a queued run looks like, see [Executions](#executions).

---

## Decision model

The authenticated workspace's opt-in to the external decision model. The
provider's base URL is a system setting (`jev_api_base`, through
`GET`/`PATCH /engine-config/settings`), and the provider key is the workspace's
`JEV_API_KEY` under [API keys](#api-keys); neither is set here.

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/decision-config` | This workspace's switch: `{"enabled": bool, "api_key_configured": bool}` |
| `PUT` | `/decision-config` | Turn it on or off: `{"enabled": true}`. Workspace admins only (`403` otherwise) |
| `POST` | `/decision-config/recommend` | Model and effort advice for a task: `{"prompt": "..."}` (1 to 12,000 characters) returns `{"model": "<model key or null>", "effort": "<profile or null>"}` |

`PUT` with `enabled: true` answers `400` when no provider URL is set on the
deployment or the workspace has no `JEV_API_KEY`, and `409` when a concurrent
save created the row first. `recommend` needs workspace membership only; it
returns both fields `null` when the model abstains or the decision model is not
available, and never changes a run's model or effort. For what the decision
model decides and sends, see [Decision model](./DECISION_MODEL.md).

---

## Other domains

The app serves considerably more than the above. These are real, and documented
in the OpenAPI schema rather than repeated here:

| Domain | Routes | What it covers |
| --- | --- | --- |
| `memory-backend` | 22 | Memory backends, Databricks Vector Search, indices |
| `database-management` | 21 | Connections, migrations, maintenance |
| `mcp` | 20 | MCP servers, tools, connection testing; the Databricks MCP catalog and the admin-only `POST /mcp/databricks/migrate-external-urls` |
| `converters` | 18 | Power BI conversion history, jobs and saved configurations, scoped to your group (mounted at `/api/v1/api/converters`); creating a template configuration (`is_template: true`), or updating or deleting one, is system-admin only |
| `chat-history` | 16 | Chat sessions and their messages |
| `prompt optimization` | 15 | GEPA prompt optimisation |
| `powerbi` | 14 | Semantic models, business mappings, field synonyms, query |
| `groups` | 12 | Teamspaces and membership |
| `Human in the Loop` | 10 | Approval gates for tool calls |
| `skills` | 16 | Skill definitions attached to agents; `POST /skills/drafts` drafts one with an LLM as a traced run (see [LLM architecture](./LLM_ARCHITECTURE.md#tracing-a-standalone-generation-call)) |
| `templates` | 9 | Prompt templates |
| `mlflow` | 9 | Experiments, traces, evaluation |
| `databricks` | 9 | Workspace configuration and auth. `POST /databricks/config` refuses a `workspace_url` that is not `https` or whose host is not the credentialed workspace (`403`); the warehouse, catalog and schema listings accept `?host=` only for admins and editors, and only for that same workspace |
| `a2a` / `a2a-agents` | 17 | Agent-to-agent protocol |
| `crews-export` | 8 | Export a crew as a standalone Databricks App or Model Serving endpoint. `GET /crews/{crew_id}/deployment/status` (editors and admins) and `DELETE /crews/{crew_id}/deployment/{endpoint_name}` (admins) only act on an endpoint that serves that crew in your group, and answer `404` for any other |
| `users` | 7 | Users and permissions |
| `Server-Sent Events` | 6 | Live run streaming |
| `schemas` | 6 | Structured-output schema definitions |
| `genie`, `agentbricks`, `databricks_knowledge` | 15 | Databricks-native tooling |
| `health` | 3 | `/health`, `/health/db`, `/health/cache` |

There is no `/health/services` and no `/version`.

---

## Conventions

**Responses are the resource itself.** Endpoints return their Pydantic model
directly — there is no `{"status": ..., "data": ...}` envelope. A list endpoint
returns a JSON array (or an object with the collection plus paging fields, e.g.
`/traces/job/{job_id}` returns `{"traces": [...]}`).

**Errors** are FastAPI's shape:

```json
{ "detail": "Human-readable message" }
```

with the meaning in the HTTP status: `400` invalid input, `401` no identity,
`403` not permitted (wrong role, or a `group_id` you do not belong to), `404`
unknown id (tenant-scoped lookups also answer `404` for another group's
resource, so ids do not leak across tenants), `409` conflict, `422` schema validation, `500` server error, `503` a
dependency such as the workspace resolver or the Databricks connection is
unavailable.

**Paging** is `limit` + `offset`, not `page`. Where a cap exists it is stated on
the route — `/executions` allows `limit` 1–100 (default 50). Endpoints without
those parameters return everything for the teamspace.

**Tenancy** is implicit. Every tenant-scoped endpoint filters by the group
derived from your identity headers; you never pass a tenant id in the path.

---

## Rate limiting

Per identity (group, falling back to client IP), applied only to the `/api/`
surface. SSE streams and health checks are exempt so a long-lived stream cannot
exhaust a window.

The limit is `600/minute`, counted in memory (a Databricks App runs one
instance). It is a constant in `src/backend/src/core/rate_limit.py`, not an
environment variable.

Exceeding it returns `429`. If the `limits` package is not installed the
middleware is a no-op — there is no limiting at all, rather than a stricter
fallback.

See `src/backend/src/core/rate_limit.py`.

---

## Keeping this page honest

The previous version of this file drifted to 38% fiction because nothing ever
compared it with the app. To check it:

```bash
cd src/backend
uv run python - <<'PY'
from src.api import api_router
from src.config.settings import settings


def walk(routes, prefix=""):
    for r in routes:
        inner = getattr(r, "original_router", None)  # an included router
        if inner is not None:
            yield from walk(inner.routes, prefix + r.include_context.prefix)
            continue
        for m in getattr(r, "methods", None) or ():
            if m not in ("HEAD", "OPTIONS"):
                yield m, prefix + r.path


for m, p in sorted(walk(api_router.routes), key=lambda x: (x[1], x[0])):
    print(f"{m:7} {settings.API_V1_STR}{p}")
PY
```

FastAPI wraps each included router, so `api_router.routes` holds wrappers rather
than routes; iterating it directly prints nothing, which reads as a clean check.

Anything in this document that is not in that output does not exist. When they
disagree, fix the document — and prefer sending people to `/api-docs`, which
cannot drift.

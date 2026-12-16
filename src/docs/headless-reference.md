# Headless reference

Every command option, `kasal.yml` key, reference kind, environment variable, validation finding, output file and Python name of Kasal's headless mode. For the steps, see [run Kasal without the UI](./headless-runs.md).

- [Commands](#commands)
- [Exit codes](#exit-codes)
- [Settings file](#settings-file)
- [Model lists](#model-lists)
- [References](#references)
- [Environment variables](#environment-variables)
- [What validate checks](#what-validate-checks)
- [What a run does](#what-a-run-does)
- [When a run counts as successful](#when-a-run-counts-as-successful)
- [Run statuses](#run-statuses)
- [Output files](#output-files)
- [Credentials in output](#credentials-in-output)
- [Python API](#python-api)
- [See also](#see-also)

## Commands

The `kasal` command dispatches on its first word. No word, or only flags, starts the server. A first word that is not `serve`, `init`, `validate` or `run` is an error with exit code 2, so a typo never starts a server. Options go after the command.

### kasal init

`kasal init [DIR] [--force]` writes a project scaffold.

| Argument | Default | Meaning |
|---|---|---|
| `DIR` | `.` | Folder to write into; created when missing |
| `--force` | Off | Overwrite files that already exist |

It writes `kasal.yml`, every `crew_*.json` example into `crews/` and every `flow_*.json` example into `flows/`. It makes sure git ignores `.kasal/` and `out/`: it writes a `.gitignore` when the folder has none and appends the missing entries to an existing one. Without `--force` it exits with code 2 when a file it would write exists. It never writes through a symbolic link: a `crews/` or `flows/` that is a link is refused, with or without `--force`.

### kasal validate

`kasal validate [RUN...] [-f FILE] [--var NAME=VALUE] [--models FILE] [--check-secrets] [--allow-host HOST] [--trust] [--verbose]` checks the settings file and the files of its runs without starting anything.

| Argument | Default | Meaning |
|---|---|---|
| `RUN...` | All runs, in the file's order | The runs to check, in the order they would execute |
| `-f`, `--file` | `kasal.yml` in the current folder | The settings file |
| `--var NAME=VALUE` | None | Set or override a variable; repeatable. `true` and `false`, in any letter case, become booleans and plain numbers (`12`, `-3`, `0.5`) become numbers. Everything else stays text, including `00123`, `2024_01`, `on`, `null` and ids |
| `--models FILE` | `models` of the file | Check with this [model list](#model-lists) instead of the one in the settings file |
| `--check-secrets` | Off | Also read each referenced secret once; signs in to Databricks |
| `--allow-host HOST` | None | Confirm the host of `server.url`; repeatable. Required for a server that is not on this machine |
| `--trust` | Off | Allow what only a file you wrote or reviewed should do; see [what validate checks](#what-validate-checks) |
| `--verbose` | Off | Print the full error with its traceback. The output is not masked and can show credentials |

Findings are printed to standard error, one per line, as `<run>: <message>`; advice that does not block a run reads `<run>: warning: <message>`. The command prints `OK: …` and exits with code 0 when nothing blocks, and exits with code 2 otherwise. For the findings, see [what validate checks](#what-validate-checks).

### kasal run

`kasal run RUN... [-f FILE] [--var NAME=VALUE] [--models FILE] [--keep-going | --fail-fast] [--parallel N] [--resume] [--out DIR] [--json] [--results DIR] [--compare-to DIR] [--margin N] [--replace] [--enable-tools] [--allow-host HOST] [--trust] [--verbose]` executes the named runs in order and stops at the first that does not succeed. With a [model list](#model-lists) it executes them once per model and carries on after a model that fails.

| Argument | Default | Meaning |
|---|---|---|
| `RUN...` | Required | The runs to execute, in order |
| `-f`, `--file` | `kasal.yml` in the current folder | The settings file |
| `--var NAME=VALUE` | None | Set or override a variable; repeatable. Read as in `kasal validate` |
| `--models FILE` | `models` of the file | A model list in a `.csv`, `.yaml` or `.yml` file, used instead of `models` in the settings file. Relative to the current folder. Also accepted by `kasal validate` |
| `--keep-going` | On with a model list, off without | Carry on after a run that does not succeed. A run that reads the output of a failed run is not started and ends as `SKIPPED` |
| `--fail-fast` | Off with a model list, on without | Stop at the first run that does not succeed; nothing more is started, for any model. Excludes `--keep-going` |
| `--parallel N` | `1` | With a model list on a deployed server: run N models side by side, at most 8. Refused in-process, and without a model list |
| `--resume` | Off | With a model list: do not run again what succeeded in the last command; see [model lists](#model-lists) |
| `--out DIR` | `output_dir` of the file | Write output here instead. Relative to the current folder; `output_dir` in the file is relative to the file |
| `--json` | Off | Print the result as JSON on standard output instead of a table |
| `--results DIR` | `<output_dir>/benchmark_results` with `--compare-to`, else nothing is recorded | With a run named `benchmark`: write the benchmark result to `DIR/<date>_<commit>/`, one `<model>.json` per model and `summary.md`. Relative to the current folder. See [benchmark flags](#benchmark-flags) |
| `--compare-to DIR` | None | With a run named `benchmark`: a result folder of an earlier command to gate against. Each regression is printed to standard error and the command exits with code 1 |
| `--margin N` | `2` | With `--compare-to`: points the share of measures at the 90 % bar may fall before the gate fails |
| `--replace` | Off | On a deployed server: overwrite a crew or flow already saved there under the same name. Without it the run is refused and nothing is changed. A crew or flow this command itself saved is replaced by a later run of it in the same command without the flag; a crew and a flow of the same name are kept apart, so a flow saved by the command does not excuse a crew of its name already on the server. In-process runs always replace |
| `--enable-tools` | Off | On a deployed server: switch on, for the whole workspace, the tools the run's crews use and that are not enabled there; needs an admin. Without it the run is refused and names them. In-process runs always enable them |
| `--allow-host HOST` | None | Confirm the host of `server.url`; repeatable. Required for a server that is not on this machine (`localhost`, `127.0.0.1` and `::1` need none) |
| `--trust` | Off | Allow what only a file you wrote or reviewed should do. Without it such a run is refused |
| `--verbose` | Off | Print the full error, and let the in-process app log to the terminal. Neither is masked: they can show credentials, so do not use it in a shared CI log |

Options may stand between run names: `kasal run config --var catalog=dev generate` names two runs. The command validates first and starts nothing when a finding blocks.

Progress goes to standard error, one line at a time. The result goes to standard output: a line per run with its status and execution id, or with `--json` this object:

```json
{
  "ok": false,
  "output_dir": "/path/to/project/out",
  "runs": [
    {
      "name": "config",
      "execution_id": "…",
      "status": "FAILED",
      "ok": false,
      "error": "…",
      "files": ["/path/to/project/out/config/result.json"]
    }
  ],
  "skipped": ["generate"]
}
```

A run whose tools flagged something has two more fields: `warnings`, the texts, and, when a tool read its input only in part, `degraded`, the names of what is missing. A run without either has neither field. Each warning is also printed to standard error when its run ends, as a line that starts with `warning: <run>:`. For more information, see [warnings and a partial read](#warnings-and-a-partial-read).

With a model list the table has one line per model and run, with the numbers of the [summary](#model-lists), and `--json` prints one entry per model instead of `runs` and `skipped`:

```json
{
  "ok": false,
  "output_dir": "/path/to/project/out",
  "models": [
    {
      "model": "sales",
      "ok": false,
      "status": "FAILED",
      "error": "generate: …",
      "seconds": 412.6,
      "measures_translated": null,
      "measures_untranslated": null,
      "measures_compared": null,
      "matching_share": null,
      "metric_views_deployed": null,
      "runs": [{"name": "config", "model": "sales", "status": "COMPLETED", "…": "…"}]
    }
  ],
  "failed": ["sales"],
  "summaries": ["/path/to/project/out/generate/summary.md"]
}
```

When the command exits with code 2 and `--json` is given, standard output holds this object instead:

```json
{"error": "2 problem(s) in /path/to/project/kasal.yml; nothing was started", "problems": ["config: …"]}
```

Four switches exist only on the command line: `--allow-host`, `--trust`, `--replace` and `--enable-tools`. They cannot be set in `kasal.yml` or through the environment, because a settings file taken from someone else must not be able to switch them on for itself.

`--allow-host` is required for every server that is not on this machine. Everything a run sends goes to `server.url`: the Databricks sign-in and, inside the crew, every credential of the run. The address can come from a file or an environment variable you did not write, so the host is confirmed where only you write.

#### Benchmark flags

`--results`, `--compare-to` and `--margin` record and gate a [Power BI migration benchmark](./powerbi/benchmark.md). They need a run named `benchmark` among the runs (the metric view generator; the `kasal init` template has one). Without it the command exits with code 2 and starts nothing. It does the same for `--margin` without `--compare-to`, for a `--compare-to` folder that holds no readable result, and for a command without a model list that does not name its model in the variable `benchmark_model`.

When the runs have returned, the command builds one record per model from `<output_dir>/benchmark/` (with a model list: `<output_dir>/benchmark/<model>/`):

- A run named `benchmark_check` (the deployer in mode `check`) is read as well when it is among the runs and succeeded. The check sends a statement again when it fails transiently (a broken or timed-out connection, HTTP 429 or 5xx; not a 401, a 403 such as an IP access list, or a SQL error). A measure that still fails that way is `not_checked`, not failing, and the answer's `summary.views_not_checked` and `warnings` (`tool_warnings` in `result.json`) name the views. When no session can be opened on the network, every view is `not_checked` and the answer keeps the shape of a check, so the benchmark is still recorded.
- The record is `live` when the answer of `benchmark` holds a comparison with Power BI, and `offline` otherwise.
- The endpoint in the record is the run's `llm_model` when its `use_llm_fallback` is true (the generator's default model when none is set), and none otherwise. It is read from the settings and the crew file, not measured.
- The class of each measure is read from the file the variable `benchmark_inventory` names, relative to the settings file, when it is set.
- A model whose `benchmark` run did not succeed is not recorded. With `--compare-to` it then counts as a regression.

The command prints one line per model and the path of `summary.md` to standard output (to standard error with `--json`). It exits with code 1 when the gate fails or when a model whose run succeeded cannot be recorded, even though every run succeeded. Without one of the three flags a `benchmark` run records nothing.

A metric view run that reconciles with more than one cycle (for example a run named `reconcile`) is not a benchmark and records nothing here. Its loop, stop reasons and result fields are in [The reconciliation loop](./powerbi/tool-86-uc-metric-view-generator.md#the-reconciliation-loop-comparing-with-power-bi).

### kasal serve

`kasal serve [--host HOST] [--port PORT] [--data-dir DIR] [--version]` starts the server and the UI, as plain `kasal` does. For more information, see [run the server with its UI](./PIP_PACKAGE.md#run-the-server-with-its-ui).

## Exit codes

The headless commands end with one of these codes:

| Code | Meaning | Returned by |
|---|---|---|
| `0` | Done: for `run`, every named run succeeded | `init`, `validate`, `run` |
| `1` | A run was attempted and did not succeed (`FAILED`, `ERROR`, `NOT_STARTED` and the other statuses that are not `COMPLETED` or `REFUSED`); the runs after it were not started. `NOT_STARTED` is a run that could not start: a reference that cannot be resolved, a `${secret:…}` whose key cannot be read (the Databricks profile itself loaded), a credential shorter than four characters, a sign-in that fails while a remote run starts, or a server that refuses the import. A run whose tool read its input only in part is `FAILED`; a warning alone does not change the code. Also: the benchmark gate of `--compare-to` failed | `run` |
| `2` | The configuration cannot be used, or a run was refused. A problem found before any run is attempted starts nothing: a blocking finding, an unknown command, a data directory in use or not Kasal's, a server address that is refused, or a Databricks profile that cannot be loaded or signed in to. A run with the status `REFUSED` changes nothing for itself. The line is whether a run was attempted: a problem before it is exit 2, a problem with an attempted run (`NOT_STARTED` included) is exit 1. So a secret that cannot be read is exit 2 under `validate --check-secrets`, which attempts no run, and exit 1 under `run`, where the run is `NOT_STARTED` | `init`, `validate`, `run` |
| `130` | Interrupted with Ctrl-C or SIGTERM. The server is asked to stop the run in flight first | `validate`, `run` |

## Settings file

`kasal.yml` is YAML, at most 1 MB. Loading is strict: a key that is not listed here is an error that names the file and the key, so a typo cannot be dropped silently. Paths in the file are relative to the folder of the file. A crew or flow file can be at most 5 MB and nested at most 100 levels deep.

This example shows every key:

```yaml
version: 1

server:
  url: ""
  data_dir: .kasal

databricks:
  profile: DEFAULT
  auth: profile

secrets:
  scope: powerbi
  keys:
    client_secret: client-secret

variables:
  catalog: main

model: ""
output_dir: out

runs:
  config:
    definition: crews/crew_ucmv_pipeline_config_generator.json
    crews: []
    tool_configs:
      Pipeline Config Generator:
        catalog: ${var:catalog}
        client_secret: ${secret:client_secret}
    inputs: {}
    model: ""
    auto_approve: false
    timeout_minutes: 120

models:
  - name: sales
    workspace_id: 00000000-0000-0000-0000-000000000011
    dataset_id: 00000000-0000-0000-0000-000000000012
    variables:
      schema_name: sales_metrics
```

The top-level keys are:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `version` | Number | Required | Must be `1` |
| `server.url` | Text | Empty | Empty runs Kasal in-process. Otherwise the base URL of a deployed Kasal. Overridden by `KASAL_SERVER_URL` |
| `server.data_dir` | Path | `.kasal` | In-process only: the folder of the SQLite database (`kasal.db`), the logs (`logs/`) and the lock file. Created private; an existing folder must be empty or already a Kasal data folder (see [the rules of a run](#what-a-run-does)). A symbolic link is refused, not followed, so the folder it points at keeps its permissions |
| `databricks.profile` | Text | `DEFAULT` | Databricks CLI profile, used with `auth: profile`. Overridden by `DATABRICKS_CONFIG_PROFILE` |
| `databricks.auth` | `profile` or `env` | `profile` | `profile` signs in with the CLI profile. `env` names no profile anywhere and uses the credentials in the environment, for example a service principal in `DATABRICKS_*` variables |
| `secrets.scope` | Text | Empty | Databricks secret scope. Overridden by `KASAL_SECRET_SCOPE` |
| `secrets.keys` | Mapping | Empty | Name used in `${secret:NAME}` to the key inside the scope |
| `variables` | Mapping | Empty | Values for `${var:NAME}`. A value keeps its YAML type. `--var` overrides and adds |
| `model` | Text | Empty | The run-level model of every run. It does not replace the model saved on an agent; see the note below |
| `output_dir` | Path | `out` | Each run writes to `<output_dir>/<run name>/` |
| `runs` | Mapping | Empty | The named runs |
| `models` | List | Empty | A [model list](#model-lists): every run is executed once per entry |

A run name starts with a letter or digit and holds only letters, digits, `.`, `_` and `-`, because it becomes a folder name. Each entry under `runs` has these keys:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `definition` | Path | Required | A crew or flow JSON file, as the UI exports it |
| `crews` | List of paths | Empty | Flow only: the crew files the flow's crew nodes point to |
| `tool_configs` | Mapping | Empty | Per tool, the options merged into every agent and task that lists the tool. For a flow, merged into every listed crew file |
| `inputs` | Mapping | Empty | Values for `{name}` placeholders in agent and task text |
| `model` | Text | Empty | The run-level model of this run; wins over the top-level `model` |
| `auto_approve` | `true` or `false` | `false` | Flow only: approve each approval gate as it is reached |
| `timeout_minutes` | Whole number above zero | `120` | After this the server is asked to stop the run and the run ends as `TIMED_OUT` |
| `dashboard` | `true` or `false` | `false` | On the run of the Metric View Deployer: when it deploys for real (`dry_run` not true), the runs `dashboard_report`, `dashboard_mapping` and `dashboard_publish` of the file follow it in the same command, unless the command line names them itself. A dry run adds none and prints why. A deploy that creates part of the views stays `FAILED` (exit code 1), and the three runs still follow it, given the views it did create (`.failed/deployed_views.json`, for this command only); `coverage.md` and the dashboard line name the views not deployed. When it created none, or timed out before the deployer answered, they are skipped and the command says why. The scaffold's `deploy` sets `true`. See [build the dashboard in the same command](./powerbi/03-migration-without-the-ui.md#build-the-dashboard-in-the-same-command) |

The rules for `tool_configs` are:

- A tool is named by its title, exactly as the tool is called in Kasal, or by its tool id.
- The options are merged into every agent node and task node that lists the tool or already has a configuration for it. Options you set win; options the file has and you do not name are kept.
- For the Power BI and metric view tools, each option name is checked against the options the tool can take from its configuration. An option the tool reads only as an argument of a call, such as `action` or `confirm_deploy` of Genie Space Sync and `action` of UCMV Workbench, is reported as not an option: set in a configuration it would never be read. For any other tool the title cannot be checked, and `kasal validate` says so.

The run-level `model` is recorded on the run and is used as the manager model of a hierarchical crew that saved none. Each agent runs on the model saved on it. To change an agent's model, edit `llm` on that agent in the crew file.

The file is not meant to hold a credential. `kasal validate` warns when a `variables` or `tool_configs` entry whose name reads as a credential (`client_secret`, `password`, `api_key`, `token` and similar) holds a typed-in value.

## Model lists

A model list runs every run named on the command line once per model. It is the `models` key of the settings file, or a file given with `--models`. Each entry has these keys; like the rest of the file, an unknown key is an error:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | Text | The `dataset_id` | The model's name. It follows the run-name rule, because it becomes a folder name. It cannot be the name of a file or folder a run writes (`result.json`, `metric_views` and the like), and two models cannot have the same name, also when only the case differs |
| `workspace_id` | Text | None | The variable `workspace_id` for this model |
| `dataset_id` | Text | None | The variable `dataset_id` for this model. Required when the entry has no `name` |
| `variables` | Mapping | Empty | Any other variable for this model |

A `--models` file is YAML (the list itself, or a mapping with the one key `models`) or CSV. A CSV file has a header row; the columns `name`, `workspace_id` and `dataset_id` are those keys and every other column is a variable of that name. A cell is read like a `--var` value, and an empty cell sets nothing.

For each model:

- **Variables.** The file's `variables`, overridden by the model's, overridden by `--var`. `${var:model_name}` is the model's name unless a variable of that name is defined.
- **Output.** The run writes to `<output_dir>/<run>/<model>/`, and `${output:RUN/FILE}` reads `<output_dir>/RUN/<model>/FILE`: a hand-off stays inside the model.
- **Crews on the server.** The crews of the run are saved as `<crew name> [<model>]` and a flow as `<flow name> [<model>]`. The route that starts a saved crew takes no tool settings, so a run's values reach its tools only through the crew as it is saved; with one crew for all models, a second model started side by side would overwrite the values of the first. The crews stay on the server after the run and are updated in place by the next command, which on a deployed server needs `--replace`.

The order is model by model: all runs of the first model, then all runs of the second. After a run that does not succeed:

| Mode | What happens |
|---|---|
| Keep going (the default for a model list) | The command carries on. A run that reads the output of a run that did not succeed in this command is not started and ends as `SKIPPED`: its input would be missing, or left over from an earlier command |
| Fail fast (the default without a model list) | Nothing more is started, for any model. With `--parallel`, the runs that are in flight finish |

`--parallel N` runs N models at once, each with its runs in order. It needs a deployed server and is refused in-process: there Kasal runs inside the command on `server.data_dir`, which one run at a time may use. The cap is 8. Every run calls Power BI, which throttles its callers; the Power BI tools wait and retry a throttled call themselves, and this command adds no retry of its own.

A model list writes two files into `<output_dir>/<run>/`, for every run of the command. They are rewritten after each model:

| File | Content |
|---|---|
| `summary.json` | `run`, `models` (how many), `succeeded`, `failed`, `not_run` (the models without a row yet) and `rows` |
| `summary.md` | The rows as a table |

A row has `model`, `status`, `ok`, `execution_id`, `seconds`, `error`, `folder`, `resumed` and five numbers. A row whose tools flagged something also has `warnings` and, for a partial read, `degraded`; `summary.md` lists the warnings per model below the table. Each number is read from a named field of a tool's answer, in the run's result or the trace of its tool calls. A number the run did not report is `null`; none is estimated:

| Row field | Tool answer | Field |
|---|---|---|
| `measures_translated` | UC Metric View Generator (the answer with `yaml` and `sql`) | Sum of `stats.<table>.translated` |
| `measures_untranslated` | Same | Sum of `stats.<table>.untranslatable` |
| `metric_views_deployed` | Metric View Deployer (the answer with `deployment_results`) | `summary.deployed`; a dry run reports 0 |
| `measures_compared` | Reconciliation (the answer with `views` and `overall`) | `overall.total_measures` |
| `matching_share` | Same | `overall.cells_aligned` as a percentage of `overall.cells_total`; `null` when no cell was compared |

The command exits with code 0 only when every model has a successful outcome for every run named. A model the command never reached counts as failed.

A run that is `REFUSED` keeps the row the last summary has for that model, so a refused command does not undo what the last one recorded. A model whose run was in flight when the command was interrupted is recorded as `STOPPED`, or as `ERROR` when the stop request did not get through.

`--resume` reads `summary.json` of each run named. A model's run is skipped when its row says `ok` with the status `COMPLETED` and `<output_dir>/<run>/<model>/result.json` still exists; its row is carried over with `resumed: true`. Once one run of a model runs again, the runs after it run again too. Without a readable summary every model runs.

The summary holds no credential: a row's error is scrubbed like every other message, and a model's variables are not written.

## References

A text value under `tool_configs` or `inputs` can contain references. They are resolved when a run starts, one run at a time, so a later run can read what an earlier run of the same command wrote.

| Reference | Resolves to | Fails when |
|---|---|---|
| `${var:NAME}` | The value of `variables.NAME` | No such variable |
| `${secret:NAME}` | The environment variable `KASAL_SECRET_<NAME>` when set and not empty; otherwise the key `secrets.keys.NAME` of the scope `secrets.scope` | The name is under neither; the scope is empty; the key cannot be read or is empty; the value is shorter than four characters (refused, and the value is not shown) |
| `${env:NAME}` | The environment variable `NAME` | It is not set; or `NAME` reads as a credential (`token`, `secret`, `password` and the like) and its value is shorter than four characters |
| `${file:PATH}` | The text of a file you keep, UTF-8, at most 5 MB. A relative path starts at the folder of `kasal.yml` | It is not a readable file, or it is too large |
| `${output:RUN/FILE}` | The text of `<output folder>/RUN/FILE`, a file the run `RUN` wrote, at most 5 MB. The output folder is the one in use, so it follows `--out` | `RUN` is not a run of the file; `FILE` is not a relative path inside the run's folder; the file does not exist or is too large |

The rules are:

- Use `${output:…}` to hand a result from one run to the next, and `${file:…}` for files of your own. The files a run writes are replaced by the next run of the same name, so an edit to one of them does not survive; keep an edited copy under another name.
- Where a reference may stand is limited unless you pass `--trust`: `${env:…}` and `${file:…}` are refused in `inputs`, and a `${file:…}` outside the folder of `kasal.yml` is refused anywhere. `${env:…}` under `tool_configs` and `${file:…}` inside the project need no flag.
- A value that is exactly one reference keeps the type of what it resolves to, so `${var:dry_run}` can be `true` and `${var:tables}` a list. A reference inside longer text is turned into text.
- `$${` writes a literal `${`.
- `KASAL_SECRET_<NAME>` upper-cases the name and replaces every character that is not a letter or digit with `_`: `${secret:client-secret}` reads `KASAL_SECRET_CLIENT_SECRET`.
- A value read from the secret scope has leading and trailing whitespace removed. A scope value is read once per command.
- The scope is read with the CLI profile when `databricks.auth` is `profile`, and with the credentials in the environment when it is `env`.
- The value of a variable is used as it is: a reference inside a variable's value is not resolved.
- A reference with an unknown kind, no name, or no closing `}` is an error. The message does not quote the text around it.
- A resolved secret is replaced in the error messages and progress lines the command prints, and in the records it writes (`result.json`, `traces.jsonl`, the report files and the summary files), in the forms described under [credentials in output](#credentials-in-output) and [output files](#output-files). Not covered: the first and last characters of a secret that a tool encodes inside a longer base64 text (they depend on the text around it), and `--verbose` output and the logs under `<data_dir>/logs`, which are not masked.

## Environment variables

These variables are read by the headless commands. The backend's own variables are in the [configuration reference](./CONFIGURATION.md).

| Variable | Effect |
|---|---|
| `DATABRICKS_CONFIG_PROFILE` | Replaces `databricks.profile` |
| `KASAL_SECRET_SCOPE` | Replaces `secrets.scope` |
| `KASAL_SERVER_URL` | Replaces `server.url`. The host must be confirmed with `--allow-host` like a URL in the file |
| `KASAL_SECRET_<NAME>` | Supplies `${secret:NAME}` without the secret scope |
| `DATABRICKS_HOST`, `KASAL_LOCAL_PROFILE` | With `auth: profile`, set by an in-process run for the lifetime of the app, then restored: the host and the profile's name, never a token. With `auth: env`, read as you set them. A `DATABRICKS_TOKEN` in the environment is used before the profile in an in-process run (local development) |
| `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` | With `auth: env`: a service principal, used for the secret scope, the remote sign-in and the in-process app |

An in-process run sets four variables regardless of your environment, and restores them afterwards: `DATABASE_TYPE=sqlite`, `SQLITE_DB_PATH=<data_dir>/kasal.db`, `LOG_DIR=<data_dir>/logs` and `LOCAL_DEV_AUTH=true`. The first three keep the run on its own database; a server's database must never be opened, because the app's startup cancels the runs it finds there. The development identity applies to the in-process app only and is withdrawn from it when the run ends.

## What validate checks

`kasal validate` reports findings per run, in the order the runs would execute, the runs a deploy with `dashboard: true` brings with it included. With a model list, what depends on a model's variables or on its own files is checked per model: a finding every model has is reported once, and any other is prefixed with the models that have it (`config: model finance: …`). These block a run:

| Finding | Detail |
|---|---|
| Unknown run | The name is not in the file |
| Unusable file | The definition, or a file under `crews`, is missing, larger than 5 MB, nested more than 100 levels deep, or not a crew or flow export; or two agents, or two tasks, of one crew have the same name. An agent is named by its `name` (else its `label`) and a task by its `label` (else its `name`); two without a name collide. One agent or task without a name is accepted: the server keeps the agent as `Unnamed Agent` and the task with an empty name |
| Flow listed as crew | A file under `crews` is a flow |
| Missing crews of a flow | The flow has crew nodes and `crews` is empty, or a crew node matches no listed file by id or by name |
| Tool nobody uses | `tool_configs` names a known tool that no agent or task of the crew lists |
| Unknown tool option | An option under `tool_configs` that the tool cannot take from its configuration, with the nearest real option: `'dryrun' is not an option of this tool (did you mean 'dry_run'?)`. Checked for the Power BI and metric view tools |
| Placeholder left | A `<YOUR_…>` value still in a tool configuration after `tool_configs` is merged in |
| Unresolved reference | A `${…}` that cannot be resolved |
| Output not available | An `${output:RUN/FILE}` whose run comes later in the same command, whose file no run can write, or whose file does not exist and whose run is not part of the command. The files of one run that do not exist are named in one finding |
| Model list not usable | A model name that is not a folder name, that is the name of a file or folder a run writes, or that two models share |
| Engine setting as input | `inputs` holds one of the 17 keys the engine reads as settings of the run. The server refuses the same names; they are listed under [run a saved crew by id](./api_endpoints.md#run-a-saved-crew-by-id) |
| Deploy without warehouse | The Metric View Deployer would create views (`dry_run` is not true) and `warehouse_id` is empty |
| Dashboard setting not usable | `dashboard: true` on a run that sets nothing for the Metric View Deployer, or in a file without one of the runs `dashboard_report`, `dashboard_mapping`, `dashboard_publish` |
| Server host not confirmed | `server.url` names a host that is not on this machine and was not passed with `--allow-host` |
| Server address | `server.url` is `http://` to a host other than `localhost`, is not an `http` or `https` address, or carries a user name or password. The run refuses it too |
| Credential under eight characters | A typed-in credential of four to seven characters: a warning, not a block. It names the place in the settings file, never the value |
| Credential too short | A typed-in credential in a run's `tool_configs` is shorter than four characters. A `${env:…}` whose name reads as a credential, and a `${secret:…}` read with `--check-secrets`, are blocking too |

These block a run unless you pass `--trust`; with it they are warnings marked `(allowed by --trust)`:

| Finding | Why it needs your word |
|---|---|
| Code execution | A crew file lets an agent execute code it writes (`allow_code_execution`). The code runs on this machine with this command's Databricks sign-in |
| Local value in inputs | `inputs` holds a `${env:…}` or `${file:…}`. Inputs become part of the task text, so the value is sent to the model and the server |
| File outside the project | A `${file:…}` under `tool_configs` reads a file outside the folder of `kasal.yml` and sends its content to the tool |
| Address from the crew file | A tool option that is an address (its name ends in `url`, `uri`, `host` or `endpoint`, or is `pbi_api_base_url`) is set in the crew file, on a tool that receives a credential from `kasal.yml`. The tool would send the credential to that address. An address you set under `tool_configs` yourself is not reported |

These are warnings; the run starts:

| Finding | Detail |
|---|---|
| Example id | A variable a run uses is still an all-zero example id of the scaffold (`00000000-0000-0000-0000-0000000000NN`) |
| Typed-in credential | A credential-named entry of `variables` or `tool_configs` holds a value instead of a reference. Blocking instead when the value is shorter than four characters (see above) |
| Approval gates | A flow has approval gates and `auto_approve` is `false`, so the run stops at the first one |
| One dashboard for every model | With a model list and `dashboard: true`, every model would write its dashboard under the same `dashboard_title` and `parent_path`, so each replaces the one before it |
| Existing output reused | An `${output:RUN/FILE}` reads a file of an earlier command because `RUN` is not part of this one |
| Unverified tool title | `tool_configs` names a title this command does not know: a custom tool, or a typo |
| Missing input | A `{name}` in agent or task text has no value under `inputs`; the text is sent as written |
| Secret in inputs | `inputs` holds a `${secret:…}`. Inputs become part of the task text sent to the model |
| Unused `crews` | `crews` is given for a crew definition |

Secrets are not read unless you pass `--check-secrets`; without it a secret passes when its name is under `secrets.keys` (and `secrets.scope` is set) or `KASAL_SECRET_<NAME>` is set. An `${output:RUN/FILE}` passes without the file when `RUN` comes earlier in the same command, because that run writes it.

## What a run does

For each named run, in order:

1. **Resolve.** The crew and flow files are loaded and checked, and the references under `tool_configs` and `inputs` are resolved. A credential shorter than four characters ends the run as `NOT_STARTED`, and the message names where it came from, never the value.
2. **Merge.** The resolved `tool_configs` are merged into the agent and task nodes of the crew file, or of every crew file listed for a flow.
3. **Refuse what must not happen unasked.** Before anything is written anywhere, the run is refused when it needs `--trust`, when a crew or flow of the same name is already saved on a deployed server and `--replace` was not given, or when a tool it needs is not enabled there and `--enable-tools` was not given. A crew or flow that this command itself saved earlier in the same command does not count as already saved: a later run of it replaces it. A refused run has the status `REFUSED`, and nothing was changed.
4. **Enable tools.** In-process, and on a deployed server with `--enable-tools`, the tools the definition lists and that are not enabled for the workspace are switched on.
5. **Import.** Each crew file becomes a crew with its own agent and task rows. A flow file is saved pointed at the imported crews.
6. **Start.** A crew starts with [`POST /crews/{crew_id}/run`](./api_endpoints.md#run-a-saved-crew-by-id); a flow with `POST /executions` and its `flow_id`. The server builds the run from what is saved.
7. **Wait.** The status is polled every two seconds until it is final, the timeout passes, or an approval gate is reached. Four consecutive failed status requests are tolerated; the fifth ends the wait, and the run is reported as lost.
8. **Write.** The run record, its conversion history and its traces are read back and written to a staging folder inside the run's output folder. When the record, the history or the traces cannot be read back, the run ends as `ERROR`.
9. **Replace or keep.** A run that completed with no tool error and every file written replaces the outputs of its folder: the earlier files the command writes are removed, the new ones are moved in, and an earlier `.failed/` is removed. Any other run keeps the outputs of the last successful run as they were, and its own files go to `<output folder>/<run name>/.failed/`. A run that could not start (`NOT_STARTED`), for example because a secret cannot be read or the server refused the import, changes nothing.

The import follows these rules:

- **The file is checked before the first call.** A value of the wrong type, and two agents or two tasks of one crew with the same name (two without a name count as one name) are refused before anything is sent. A single agent or task without a name is accepted, as the server accepts it.
- **Nothing existing is touched until the crew is saved.** New agent and task rows are created first; a failure up to and including the save of the crew deletes exactly what was created and leaves the installation as it was. Only then are existing rows updated, and last the rows the file no longer has are deleted.
- **A crew or flow of the same name is updated in place.** The crew keeps its id; its agent and task rows are matched by name and updated, so their ids do not change and saved flows keep pointing at them. Rows the file no longer has are deleted unless another crew lists them, a flow mentions them, or a task that stays is still assigned to the agent.
- **A re-import leaves nothing behind.** A setting the file no longer sets is taken back to "not set" on the row. A few settings cannot be cleared through the API and keep the value the row had: on an agent `llm`, `function_calling_llm`, `max_execution_time`, `embedder_config` and `date_format`; on a task `agent_id`, `converter_cls` and `callback_config`.
- **Nothing is filled in on a new row.** A field the file does not set is not sent, and the server's default applies.
- **In-process, an import always replaces and tools are always enabled.** The data directory is the project's own.
- **A flow's crews are matched by id, then by name.** A task the flow names is matched by its id, then by its name; a crew with a single task needs neither.

## When a run counts as successful

A run succeeded when all four hold:

1. Its final status is `COMPLETED`.
2. No tool reported an error in its answer.
3. No tool marked its answer as a partial read (`degraded`).
4. No output file was held back.

The tools answer a failure as text and the run still ends `COMPLETED`, so the status alone would let a deploy that created nothing pass. These answers count as tool errors, and no others:

| Answer | Returned by |
|---|---|
| An object that is only `{"error": "<text>"}`, as the whole answer or as one entry | Pipeline config generator, metric view generator, deployer, validator |
| The whole answer `{"error": "<text>", …}` whose other keys only explain the failure (`detail`, `details`, `message`, `hint`, `payload_sent`, `http_status`, `status_code`) or say it failed (`success` / `ok` false). An answer with any other key, an empty `error`, or `success: true` is a result | Genie space generator (`Genie API returned HTTP 403` with `detail` and `payload_sent`), Genie space sync. Before 2026-12-16 the generator's refusal ended the `pipeline` flow `COMPLETED` with exit code 0 and no space |
| An entry of `deployment_results` or `results` whose `status` is `error`, `failed`, `fail`, `deployed_incomplete` or `deployed_grants_incomplete` | Deployer, per view: the statement failed, the deployed view exposes none of its measures, or its grants were not put back |
| `deployment_results` with entries, none of them `validated` or `deployed…` | Deployer: every view was skipped (its definition is empty or its source is still a TODO), so nothing was deployed |
| `zero_view_diagnosis` filled and no view in `yaml` | Metric view generator: nothing could be generated; the diagnosis says why. The catch-all `none_allocated_measures` does not count as a view |

A verdict is not a failure: a validator's `INVALID` or `REVIEW`, a deployer check's `failing` or `differs`, a single `skipped` view beside deployed ones, and the `status: error` lines of the config generator's enrichment log leave the run successful. Read them in `result.json`.

A crew's result is its tool's answer. A flow's result is the answer of its last crew only, so for a flow the answers of the tools that ran before it are read from the run's traces. When a tool was called more than once in a task, its last answer counts.

A run with a tool error, a partial read or a held-back file is reported as `FAILED` and the command exits with code 1. A tool error, a warning or a partial read can only be found when the tool's answer arrives as JSON. An agent that rewrites the answer in its own words hides it.

A run in which no tool was called has no answer to read. When its traces show the agents at work and no tool call, while its crews list tools, the command prints `warning: <run>: no tool was called: …` and carries it into `--json` and the summary row. A crew run whose only task answers with its tool's result (`result_as_answer`) exists to call that tool, so there it is a failure: the run is `FAILED` with `no tool was called` as the reason. The standalone validator once ended `COMPLETED` with the agent's request for its inputs as the answer.

### Warnings and a partial read

A tool that did its work, but not all of it, says so in its answer. Both fields are read where the errors are read: in the run's result, then in the answers of the tool calls in its traces.

| Field of the answer | Meaning | What the command does |
|---|---|---|
| `warnings`, a list of texts | Something to know: a fallback was used, an optional source was not available | Prints each as `warning: <run>: <text>` to standard error when the run ends, writes them to `result.json` as `tool_warnings`, and carries them into `--json` and the summary row. The status and the exit code do not change |
| `degraded`, a list of names | The tool could not read an input although the model has it. The Pipeline Config Generator names `table_sources` when no table's Power Query could be read, and `model_definition` when the model's TMDL kept failing after it was asked again | The run is `FAILED`, the message names what is missing and says to run it again, and the command exits with code 1 before the next run starts. `pipeline_config.json` and the hand-off files are not written; `result.json` names them under `withheld` |

The files are withheld so that a later command cannot build on a partly read model without being told. `kasal run generate` after a degraded `config` run is refused: the message names the missing files and says that the last `config` run read the model only in part. Run `kasal run config generate` again. What the tool answered is still in `result.json` under `result`, to read.

An input the conversion cannot do without is not a partial read but an error: when the Pipeline Config Generator cannot read the model's relationships, it answers with an error and nothing is generated. For more information, see [when a Power BI call fails](./powerbi/tool-90-pipeline-config-generator.md#when-a-power-bi-call-fails).

A warning passes through the same replacement of credentials as every other text the command prints or writes.

## Run statuses

`kasal run` prints one of these for each run:

| Status | Meaning |
|---|---|
| `COMPLETED` | The run succeeded, by the rule above |
| `FAILED` | The server reported a failure, a tool reported an error, a tool read its input only in part, or a file was held back |
| `CANCELLED`, `STOPPED`, `REJECTED` | The server's final status for a run that was stopped or whose approval was refused. `STOPPED` is also written by this command for a run it asked to stop on Ctrl-C or SIGTERM |
| `REFUSED` | The run needs `--trust`, `--replace` or `--enable-tools` and the flag was not given. Nothing was started and nothing was changed on the server; the command exits with code 2 |
| `NOT_STARTED` | A reference could not be resolved (a secret that cannot be read, or one shorter than four characters, included), a file could not be used, or the server refused the import or the start. The command exits with code 1: the run was attempted |
| `WAITING_FOR_APPROVAL` | A flow reached an approval gate and `auto_approve` is `false` |
| `TIMED_OUT` | `timeout_minutes` passed; the message says whether the server stopped the run |
| `ERROR` | Contact with the run was lost while waiting; or the run completed and its record, history or traces could not be read back, or its output could not be written |
| `SKIPPED` | An earlier run of the same command did not succeed. With `--keep-going` (the default for a model list): the run reads the output of a run that did not succeed |

For a failed in-process run the message ends with the log file to read: `<data_dir>/logs/crew.log` for a crew, `flow.log` for a flow.

## Output files

A run writes to `<output folder>/<run name>/`. The files there are the outputs of the last run of that name that **succeeded**. A run that did not succeed leaves them in place, so a downstream `${output:...}` still reads the last good result; the failed run's `result.json`, `traces.jsonl` and any partial files are kept in `<output folder>/<run name>/.failed/` (the latest failed run only, removed by the next successful one), and the command prints where. A successful run replaces the files this command writes: the files of the table below and, inside `metric_views/`, `sql/` and `mappings/`, the files with the endings the command gives them. Anything else in the folder is yours and stays. A file exists only when the run has its content. A model list keeps the same rule in `<output folder>/<run name>/<model>/`. Every run that reads an output from a folder whose last run failed is warned (`warning: config: the last run failed at <local time and zone> (<first line of its first tool error, else of its error>); using the outputs of …`), and is not blocked; `kasal validate` shows the same warning. The warning is gone once a later run of that folder succeeds.

| File | Content | Source |
|---|---|---|
| `result.json` | Id, status, error, run name, type, crew or flow id, model, timestamps, the result, and the seven lists below | The run record |
| `traces.jsonl` | One trace event per line | The run's traces |
| `pipeline_config.json` | The proposed pipeline configuration | Newest `pipeline_config` row of the conversion history; the config generator's answer when the history has none |
| `measures.json` | Every measure with its DAX, as the config generator read it. Feeds `measures_json` of the UC Metric View Generator | `measures_json` of the config generator's live answer |
| `mquery.json` | The query behind each table. Feeds `mquery_json` | `mquery_json` of the same answer |
| `relationships.json` | The model's relationships. Feeds `relationships_json` | `relationships_json` of the same answer |
| `visual_usage_index.json` | Where each measure is drawn. Feeds `visual_usage_index` | `visual_usage_index` of the same answer |
| `implicit_column_measures.json` | Columns a visual aggregates without a measure. Feeds `implicit_column_measures` | `implicit_column_measures` of the same answer |
| `report_scope.json` | The report-scope draft. Feeds `report_scope` | `report_scope` of the same answer |
| `metric_views/<view>.yml` | One metric view definition per view | The `uc_metrics` rows of the conversion history; the run's result when there are none |
| `metric_views.json` | The metric view definitions as one JSON object, `{view name: YAML text}`: the form the Metric View Deployer takes as `yaml_specs_json`. The worklist `none_allocated_measures` is left out. A view that a later generator call of the run left empty is not written, also when an earlier call had a definition for it | Same |
| `sql/<view>.sql` | The statement that deploys that view | Same |
| `mappings/<view>.mapping_candidates.yml` | Draft mapping between Power BI and the metric view | Same |
| `report.md` | The migration report | The generator's live answer |
| `review.csv` | One row per measure with status and reason | The generator's live answer |
| `scope.csv` | The report-scope decision per object | The generator's live answer |
| `deployed_views.json` | The views a real deploy created: `deployment_results` (each with its full `view_name`) and `yaml`, for the views whose status is `deployed` or `deployed_grants_incomplete`. Not written for a dry run. Feeds `ucmv_output` of the PBI Visual-UCMV Mapper. A deploy that failed with some views created writes it to `.failed/`, and the dashboard runs of the same command read it from there | The Metric View Deployer's answer |
| `report_references.json` | The report's pages and visuals. Feeds `report_references_json` of the mapper | The Power BI Report References Tool's answer with `output_format: json` |
| `visual_mappings.json` | Each visual and the view it maps to (`ucmv_view` null: maps to none). Feeds `visual_mappings_json` of the Databricks Dashboard Creator | The mapper's answer |
| `dashboard.json` | The dashboard: id, URL, name, `parent_path`, `path`, whether it was published, and the coverage per visual and page | The creator's answer |
| `coverage.md` | The coverage report: every visual of the report and what became of it, with the reason for each one left out | `coverage_report` of the creator's answer |

The three files of one view share a file name: every run of characters other than letters, digits, `.`, `_` and `-` in the view name becomes `_`. `metric_views.json` keeps the original view names as its keys. When several generator calls of one run produced the same view, the later one wins. The generator's worklist of measures it could not place on any table, `none_allocated_measures`, is written to `metric_views/` like a view and left out of `metric_views.json`: it is not something to deploy.

`result.json` carries seven lists:

| List | Content |
|---|---|
| `tool_errors` | The tool failures found in the result |
| `tool_warnings` | What the tools flagged in `warnings` and did not fail on |
| `degraded` | The inputs a tool could not read although the model has them. Not empty: the run is `FAILED` |
| `withheld` | `pipeline_config.json` and the hand-off files of a run with a `degraded` answer, which were not written for that reason |
| `skipped` | Files that were not written because they contain a credential of the run |
| `unavailable` | Of `report.md`, `review.csv`, `scope.csv` and the six hand-off files, the ones that could not be recovered |
| `redactions` | Where a value in `result.json` or `traces.jsonl` was replaced because its key names a credential |

`report.md`, `review.csv` and `scope.csv` exist only in the generator's live answer; the conversion history does not store them. They are taken from the run's result, or from the trace of the tool call when the result is another crew's answer, as in a flow. When the generator stored views and neither place holds its answer whole, the three are listed under `unavailable`.

The six hand-off files (`measures.json` to `report_scope.json`) are what a flow hands from the config crew to the generator crew. Run as two commands, the `generate` run reads them with `${output:config/<file>}`; without them the generator reads the model again through the Power BI API, where many measures come back as a bare column name instead of their DAX. They exist only in the config generator's live answer: the history row holds the measures in another shape. They are taken from the run's result, or from the trace of the tool call when the result is the agent's summary or another crew's answer. Set `result_as_answer: true` for the Pipeline Config Generator, as the scaffold does, so that the result is the tool's answer. A file is written whenever the answer has its key, also when the value is empty. When the run stored a pipeline configuration and neither place holds the answer whole, the six are listed under `unavailable`.

On Linux and macOS the data directory, the output folders and the files in them are readable by their owner only (`0700` and `0600`). A data directory that does not exist is created for its owner only. An existing folder is made private only when it is empty or already holds a Kasal database or lock file (`kasal.db`, `.kasal.lock`). Any other folder with files in it, such as a home folder given as `data_dir: ~`, is refused and its permissions are left as they are.

## Credentials in output

Credentials are kept out of the files in these ways:

- **Inputs are never written.** They hold the tool configurations the run started with.
- **By value, in the records.** In `result.json`, `traces.jsonl` and the three report files, every credential of the run is replaced wherever it occurs, also in its JSON-escaped, URL-quoted (either case of the hex digits) and base64 forms. Base64 of a longer text is covered too: every group of the base64 text that the secret fixes is replaced, at each of the three alignments. A secret inside a longer token, such as `user:secret@host`, is replaced where it stands. This covers every value from `${secret:…}` and from `${env:…}`, every value under a credential-named key however it got there, the sign-in token of the run, and the values of `DATABRICKS_TOKEN`, `DATABRICKS_CLIENT_SECRET` and `DATABRICKS_API_KEY` when they are in the environment. A credential shorter than four characters is refused before the run starts, so none reaches this step.
- **By key, in the records.** In `result.json` and `traces.jsonl`, a value under a key that names a credential is also replaced by `***REDACTED***`, also where the key and value appear inside text. Inside text the value runs to the end of the line, or to a `,` `;` `&` separator or a following `key=` pair; after an auth scheme word (`Bearer`, `Basic`, `Token`, `Digest`) the scheme is kept and the credential after it is replaced. The password of `scheme://user:secret@host` and of `curl -u user:secret` is replaced.
- **Data for the next step is never rewritten.** Metric view definitions, their SQL, the mappings, `metric_views.json`, `pipeline_config.json` and the six hand-off files are consumed by the next step, so they are not changed and not judged by key names; a measure called `Token Count` is not a credential. One that contains a credential of the run is not written. It is named under `skipped`, and the run fails.
- **Logs and `--verbose` are not masked.** The files under `<data_dir>/logs` are the backend's own logs, and `--verbose` prints them and the full error. Both can show credentials.

**Credentials of four to seven characters.** A run uses such a credential, and warns. `run` prints one line per credential, such as `warning: <run>: ${secret:NAME} (key 'K' of the secret scope) is shorter than 8 characters: every text equal to it is shown as REDACTED, so outputs may be over-redacted`, and `validate` prints the same as a warning, for a typed-in credential too (naming its place in the settings file). The value is never printed; the warning names the key or variable. The run is not refused, because leaking a short secret costs more than over-redacting ordinary words equal to it. Under four characters the run is refused.

The same rule decides which keys name a credential for the typed-in warning, for collecting values to mask and for redaction. Long hints such as `secret`, `password`, `credential`, `api_key`, `authorization`, `bearer`, `private_key` and `connection_string` match anywhere in the name; `token`, `pat`, `sas` and `pwd` match only as a whole word, so `max_tokens` and `parent_path` are not credentials. A key whose last word says it refers to one, such as `secret_scope` or `client_secret_name`, is not a credential.

## Python API

`kasal.sdk` exposes the pieces the commands use. `import kasal.sdk` loads nothing but the module itself; names are loaded on first use, and only an in-process run imports the backend. The names in `kasal.sdk.__all__` are kept stable:

| Name | What it is |
|---|---|
| `load_settings`, `Settings`, `RunSpec`, `ModelSpec`, `SettingsError` | The settings file. A `ModelSpec` is one entry of a model list: `name` and `variables` |
| `load_models` | Reads a model list from a `.csv`, `.yaml` or `.yml` file |
| `validate`, `Problem` | What `kasal validate` calls. A `Problem` has `run`, `message` and `blocking`, and prints as the command prints it |
| `run`, `RunOutcome` | What `kasal run` calls. A `RunOutcome` has `name`, `execution_id`, `status`, `error`, `files`, `ok` and `as_dict()`, and also `model` (empty without a model list), `seconds`, `metrics` and `resumed` |
| `RunMetrics`, `ModelResult`, `model_results` | The numbers of a run (`measures_translated`, `measures_untranslated`, `measures_compared`, `matching_share`, `metric_views_deployed`; `None` where the run reported none), and one model across the runs of a command: `model`, `runs`, `ok`, `status`, `error`, `seconds`, `metrics` |
| `Resolver`, `ResolutionError` | Reference resolution |
| `load_definition`, `Definition`, `DefinitionError` | Crew and flow files |
| `local_app`, `remote_app`, `databricks_env`, `TransportError` | Kasal in this process, or a deployed server. Both are `async with` blocks that yield an `httpx.AsyncClient` |
| `KasalClient`, `KasalError`, `ApprovalRequired`, `ExistsError` | Import, start, wait, read results |

The modules behind them (`kasal.sdk.settings`, `secrets`, `definitions`, `transport`, `client`, `artifacts`, `validation`, `runner`, `models`, `outcomes`, `summary`) can be imported directly, for example `with_tool_configs` from `kasal.sdk.definitions` and `write_run_outputs` from `kasal.sdk.artifacts`. Those names are not covered by the stability promise.

Run the runs of a settings file in-process:

```python
import asyncio
from pathlib import Path

from kasal.sdk import load_settings, run, validate


def main() -> None:
    settings = load_settings(Path("kasal.yml"))
    problems = validate(settings, ["config"])
    for problem in problems:
        print(problem)
    if any(problem.blocking for problem in problems):
        raise SystemExit(2)
    outcomes = asyncio.run(run(settings, ["config"], on_event=print))
    for outcome in outcomes:
        print(outcome.name, outcome.status, outcome.execution_id, outcome.error)


if __name__ == "__main__":
    main()
```

The main guard is required for an in-process run. A run executes in a child process that imports the calling script again; without `if __name__ == "__main__":` the child would start a second app. `local_app` refuses to start inside such a child and says so. The `kasal` command is not affected.

`run` takes `replace`, `allow_hosts`, `trust` and `enable_tools` as keyword arguments, with the meaning of the command-line switches of those names; `replace` defaults to true in-process and false on a deployed server. `validate` takes `trust` and `allow_hosts` the same way. A refused run comes back as a `RunOutcome` with the status `REFUSED`.

`run` also takes `models`, `keep_going`, `parallel` and `resume`, with the meaning of the command-line flags. `models` is a list of `ModelSpec`; `None` takes the `models` of the settings and an empty list runs without one. `keep_going=None` is the default of the command: true for a model list. A value the command would refuse (`parallel` above 8, or above 1 in-process) raises `SettingsError` before anything is started. Run a model list and read one result per model:

```python
import asyncio
from pathlib import Path

from kasal.sdk import load_models, load_settings, model_results, run


def main() -> None:
    settings = load_settings(Path("kasal.yml"))
    models = load_models(Path("models.csv"))
    names = ["config", "generate"]
    outcomes = asyncio.run(run(settings, names, models=models, on_event=print))
    for result in model_results(outcomes, names, [model.name for model in models]):
        print(result.model, result.status, result.metrics.measures_translated, result.error)


if __name__ == "__main__":
    main()
```

Drive a deployed Kasal step by step with the client:

```python
import asyncio
from pathlib import Path

from kasal.sdk import ExistsError, KasalClient, load_definition, remote_app
from kasal.sdk.artifacts import write_run_outputs


async def main() -> None:
    crew_file = load_definition(Path("crews/my_crew.json"))
    async with remote_app("https://example.com", profile="DEFAULT", allow_hosts=["example.com"]) as http:
        client = KasalClient(http)
        try:
            crew = await client.import_crew(crew_file, replace=False)
        except ExistsError as exists:
            raise SystemExit(f"not replaced: {exists}")
        execution_id = await client.run_crew(crew.crew_id, inputs={"topic": "sales"})
        record = await client.wait(execution_id, timeout_seconds=3600)
        written = write_run_outputs(
            Path("out/my_crew"),
            execution=record,
            history=await client.history(execution_id),
            traces=await client.traces(execution_id),
        )
        print(record["status"], written.tool_errors, written.skipped)


if __name__ == "__main__":
    asyncio.run(main())
```

`KasalClient` has these methods; all are coroutines:

| Method | Returns | Notes |
|---|---|---|
| `missing_tools(tool_ids)` | The ids that are not enabled for the caller's workspace | Reads only |
| `ensure_tools(tool_ids)` | The ids it enabled | Raises `KasalError` for a tool the server does not know, and with status 403 naming the tools when the caller may not enable them |
| `find_existing(crews=, flow=None)` | The crews and the flow of these names the server already has, for example `["crew 'Sales'", "flow 'Nightly'"]` | Reads only. Names are compared exactly |
| `import_crew(definition, replace=True)` | `ImportedCrew` | Updates a crew of the same name in place. With `replace=False` raises `ExistsError` and changes nothing |
| `import_flow(definition, crews, replace=True)` | The flow id | `crews` are the `ImportedCrew` results of the flow's crews |
| `run_crew(crew_id, inputs=None, model=None)` | The execution id | Starts the crew as saved |
| `run_flow(flow_id, inputs=None, model=None)` | The execution id | Starts the flow as saved |
| `status(execution_id)` | The status, upper-cased | None |
| `wait(execution_id, poll_seconds=2.0, timeout_seconds=None, auto_approve=False, on_status=None)` | The run record | Raises `ApprovalRequired` at a gate when `auto_approve` is off, and `TimeoutError` after asking the server to stop the run |
| `execution(execution_id)` | The run record | Includes `result` |
| `traces(execution_id)` | A list of trace events | Empty when none were recorded |
| `history(execution_id)` | A list of conversion-history rows | Where metric views and the pipeline configuration are stored |
| `stop(execution_id)` | The server's answer | Only a running run can be stopped |

Every failed request raises `KasalError` with `status_code` and `detail`. The message never contains the request body, because bodies carry tool configurations.

The transports take these arguments:

| Function | Arguments | Notes |
|---|---|---|
| `local_app(data_dir, extra_env=None, quiet=True)` | The data directory; variables to set while the app runs | One process serves one data directory. Raises `TransportError` when the directory is in use, the backend is not installed, or the caller is the child process of a run |
| `remote_app(url, *, profile, allow_hosts=())` | The server address; `profile` is a CLI profile name, or `None` for the credentials in the environment (keyword only, required); the hosts the server may be on | Raises `TransportError` for a host that is not on this machine and not in `allow_hosts`. Redirects are not followed |
| `databricks_env(profile)` | A CLI profile | Returns `DATABRICKS_HOST` and a short-lived `DATABRICKS_TOKEN` to pass to `local_app` as `extra_env` |

`write_run_outputs(out_dir, execution=, history=, traces=, secrets=())` returns `WrittenOutputs` with `files`, `skipped`, `tool_errors`, `tool_warnings`, `degraded` and `withheld`. A `RunOutcome` has `warnings` and `degraded`. It removes nothing; `run` calls `remove_previous_outputs` from the same module once a run has started.

## See also

- [Run Kasal without the UI](./headless-runs.md)
- [Power BI to metric views without the UI](./powerbi/03-migration-without-the-ui.md)
- [Installing Kasal with pip](./PIP_PACKAGE.md)
- [API endpoints reference](./api_endpoints.md)
- [Configuration reference](./CONFIGURATION.md)

Back to the [documentation hub](./README.md).

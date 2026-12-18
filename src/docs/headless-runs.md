# Run Kasal without the UI

How to run exported crews and flows from a terminal, a script or CI with the `kasal` pip package: no browser, no port. For engineers who keep their workflows in a repository and want repeatable runs.

- [At a glance](#at-a-glance)
- [Before you begin](#before-you-begin)
- [Create a project](#create-a-project)
- [Store the credentials](#store-the-credentials)
- [Choose where Kasal runs](#choose-where-kasal-runs)
- [Switches that exist only on the command line](#switches-that-exist-only-on-the-command-line)
- [Sign in to Databricks](#sign-in-to-databricks)
- [Validate and run](#validate-and-run)
- [Run a list of models](#run-a-list-of-models)
- [Read the output](#read-the-output)
- [Run your own crew or flow](#run-your-own-crew-or-flow)
- [Run in CI](#run-in-ci)
- [Troubleshoot a run](#troubleshoot-a-run)
- [Limits](#limits)
- [Verification status](#verification-status)
- [Related](#related)

## At a glance

A headless project is three things: the crew and flow JSON files exactly as the UI exports them, one settings file (`kasal.yml`), and the `kasal` command.

```mermaid
flowchart LR
    subgraph P["Your project folder"]
        Y["kasal.yml<br/>runs, variables,<br/>names of secrets"]
        J["crews/*.json<br/>flows/*.json"]
    end
    S[("Databricks<br/>secret scope")]
    R{{"kasal run &lt;run&gt;"}}
    Y --> R
    J --> R
    S -->|"credentials, read at start"| R
    R -->|"server.url empty"| L["Kasal in this process<br/>SQLite and logs in .kasal/"]
    R -->|"server.url set"| D["Deployed Kasal<br/>Databricks App"]
    L --> O["out/&lt;run&gt;/<br/>result.json, traces.jsonl,<br/>metric_views/, sql/, …"]
    D --> O
```

Each `kasal run` does the same six things for every run you name:

```mermaid
flowchart LR
    A["1 · Resolve<br/>the references"] --> R["2 · Refuse<br/>what was not asked for"]
    R --> C["3 · Enable tools,<br/>import the crew or flow"]
    C --> D["4 · Start"]
    D --> Z["5 · Remove the last<br/>run's files, wait"]
    Z --> E["6 · Write<br/>out/&lt;run&gt;/"]
```

The commands, in the order you use them:

| Command | What it does | Needs credentials |
|---|---|---|
| `kasal init [DIR]` | Writes `kasal.yml`, example crews and flows, and the `.gitignore` entries | No |
| `kasal validate` | Checks `kasal.yml` and the crew and flow files; starts nothing | No |
| `kasal validate --check-secrets` | Also reads each referenced secret once | Yes |
| `kasal run RUN...` | Runs the named runs in order; stops at the first that does not succeed | Yes |

Use this table to decide where Kasal runs:

| Situation | Mode | Set in `kasal.yml` |
|---|---|---|
| A laptop or a CI runner, nothing deployed | In-process | `server.url: ""` |
| A Kasal is deployed and should keep the run history | Remote | `server.url: https://<your-app>.databricksapps.com`, and `--allow-host` on the command line |
| A flow has approval gates a person should answer in the UI | Remote | `server.url`, and `auto_approve: false` |

## Before you begin

You need:

- The `kasal` package on Python 3.11. For more information, see [installing Kasal with pip](./PIP_PACKAGE.md).
- A way to sign in to Databricks: the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) with a profile (`databricks auth login --host https://<workspace-host> --profile <profile>`), or a service principal in `DATABRICKS_*` environment variables.
- A crew or flow to run. The scaffold brings the Power BI to metric view examples; your own exports work the same way.
- For a remote run: a deployed Kasal you can sign in to, and a role there that may create crews and run them.

## Create a project

Scaffold a project folder:

```bash
kasal init my-project
cd my-project
```

`kasal init` writes these and refuses to overwrite existing files unless you pass `--force`:

| Path | Content |
|---|---|
| `kasal.yml` | The settings file, with the example runs of the Power BI to metric view pipeline |
| `crews/` | The example crew JSON files |
| `flows/` | The example flow JSON files |
| `reference/` | Sample data the example crews name: the Genie Space configuration of the IOM004 example (its `<YOUR_CATALOG>` and `<YOUR_SCHEMA>` placeholders to replace) and a sample Report References answer |
| `.gitignore` | `.kasal/` and `out/`; added to an existing `.gitignore` when they are missing |

Open `kasal.yml` and set the values under `variables` and the scope and key names under `secrets`. The file holds names, never credentials. For every key, see the [`kasal.yml` reference](./headless-reference.md#settings-file).

## Store the credentials

A value written `${secret:NAME}` in `kasal.yml` is read when a run starts. It is looked up in this order:

1. The environment variable `KASAL_SECRET_<NAME>` (name upper-cased, any character that is not a letter or digit replaced by `_`), when it is set and not empty.
2. The key `secrets.keys.<NAME>` of the Databricks secret scope `secrets.scope`.

A value shorter than four characters is refused, because it is almost always a mistake and could not be hidden in the output. The run is `NOT_STARTED`; the message names the variable or the key, never the value. A value of four to seven characters is used, with a warning that names its key (see [credentials in output](./headless-reference.md#credentials-in-output)).

Create the scope and store each value from your own terminal, one command at a time:

```bash
databricks secrets create-scope powerbi --profile <profile>
databricks secrets put-secret powerbi client-secret --profile <profile>   # prompts for the value
databricks secrets put-secret powerbi tenant-id --string-value <tenant-id> --profile <profile>
databricks secrets list-secrets powerbi --profile <profile>              # key names only
```

Then check that every referenced secret can be read:

```bash
kasal validate --check-secrets
```

`kasal validate` prints a warning when a setting whose name reads as a credential (`client_secret`, `password`, `token` and similar) holds a typed-in value instead of a reference.

## Choose where Kasal runs

`server.url` decides it.

**In-process (`server.url` empty).** `kasal run` loads the backend into its own process. Nothing listens on a port and no UI is served. The database (SQLite) and the logs live in `server.data_dir`, `.kasal` next to `kasal.yml` by default. That folder must be new, empty, or one Kasal used before (it holds `kasal.db` or `.kasal.lock`); another folder with files in it is refused, and its permissions are not changed.

- One command at a time uses a data directory. The app's startup cancels every run its database lists as running, so a second `kasal run` on the same directory is refused with `another kasal run is using …`.
- Requests run as the local development user (`dev@localhost`). That identity is confined to the in-process app and withdrawn when the run ends.
- The data directory keeps the imported crews, the run history and the logs between runs. It holds the tool settings of the imported crews, credentials included, so it is readable by its owner only and `kasal init` keeps it out of git. Delete it to start fresh.
- A crew or flow of the same name is always updated in place, and the tools a run needs are always enabled: the data is the project's own.
- An in-process run ends with the command: a run that is still waiting when the command exits does not continue.

**Remote (`server.url` set).** `kasal run` talks to a Kasal that is already running, for example a Databricks App.

- The address must be `https`; plain `http` is accepted for `localhost` only.
- You confirm the server's host on the command line with `--allow-host HOST`, for `kasal run` and for `kasal validate`. Only a server on this machine (`localhost`, `127.0.0.1`, `::1`) needs none. The reason: everything a run sends goes to that address, including the Databricks sign-in and, inside the crew, every credential of the run, and the address can come from a file or an environment variable you did not write.
- Each request carries your Databricks sign-in token. Redirects are not followed. The client sends no identity headers of its own: the Apps proxy sets them.
- The run executes as you, in your workspace on that server, and appears in its run history.
- Nothing on the server is replaced unless you say so. When a crew or flow of the same name is already saved there, the run is refused, the message names it, and nothing is changed. Pass `--replace` to update it in place; agent and task rows keep their ids, so saved flows keep working.
- Tools are not switched on unless you say so. When a tool the run needs is not enabled for your workspace, the run is refused and the message names the tools. Pass `--enable-tools` to switch them on for the whole workspace, which needs an admin, or enable them in the UI.

Run against a deployed server like this:

```bash
kasal validate --allow-host kasal.example.com
kasal run config --allow-host kasal.example.com --replace --enable-tools
```

## Switches that exist only on the command line

Four switches cannot be set in `kasal.yml` or through the environment, because a settings file taken from someone else must not be able to switch them on for itself:

| Switch | What it allows | Without it |
|---|---|---|
| `--allow-host HOST` | Sending the run and its credentials to that server | Every run is blocked |
| `--replace` | Overwriting a crew or flow of the same name on a deployed server | The run is `REFUSED`; nothing is changed |
| `--enable-tools` | Switching on the tools a run needs on a deployed server | The run is `REFUSED` and names the tools |
| `--trust` | What only a file you wrote or reviewed should do: a crew that executes code it writes, an environment variable or local file put into `inputs`, a file read from outside the project, an address in a crew file on a tool that receives a credential | The run is blocked |

In-process runs always replace and always enable tools, because the data directory is the project's own. `--trust` and the checks behind it apply in both modes. For the exact findings, see [what validate checks](./headless-reference.md#what-validate-checks).

## Sign in to Databricks

`databricks.auth` decides which Databricks credential is used, everywhere a run needs one:

| `databricks.auth` | Secret scope | Remote server | In-process models and SQL | Use it for |
|---|---|---|---|---|
| `profile` (default) | Read with the CLI profile | The profile's access token, asked for per request and renewed by the SDK when it nears expiry | `DATABRICKS_HOST` and the profile's name (`KASAL_LOCAL_PROFILE`) are set for the lifetime of the app; no token is stored | A person at a terminal |
| `env` | Read with the credentials in the environment | The token of those credentials | Nothing is set; the app uses `DATABRICKS_HOST` with `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`, or with `DATABRICKS_TOKEN` | CI, and unattended runs that must outlast a CLI sign-in |

With `profile`, every Databricks call asks the Databricks SDK for a current token. The SDK renews an OAuth token when it nears expiry, so a run longer than an hour keeps its access; no token is copied into the environment or the crew processes. What a run cannot renew is the CLI sign-in itself: `databricks auth login` ends with a refresh token that Databricks limits in time, and when that ends the next call fails with a sign-in error. How long that refresh token lasts was not measured for this behaviour. For an unattended run that must outlast a CLI sign-in, use `auth: env` with a service principal, or a remote server.

The profile is `databricks.profile`, overridden by the `DATABRICKS_CONFIG_PROFILE` environment variable. With `auth: env` no profile is read at all.

## Validate and run

Check the project, then run one or more runs by name:

```bash
kasal validate                 # everything, offline
kasal run config               # one run
kasal run config generate      # two runs, in order
kasal run config --var catalog=dev --out /tmp/try   # override a variable and the output folder
kasal run config --json > result.json               # the result as JSON
```

`kasal run` validates first and starts nothing when a finding blocks. Runs execute in the order you name them and stop at the first that does not succeed; the remaining runs are reported as `SKIPPED`. A `--var` value of `true` or `false` (in any letter case) becomes a boolean and a plain number (`12`, `-3`, `0.5`) a number; everything else stays text, including `00123`, `2024_01`, `on`, `null` and ids.

Progress is printed to standard error one line at a time, and the result to standard output, so the result can be piped. The ids and counts in this example are illustrative:

```text
starting Kasal in-process (data in /path/to/my-project/.kasal)
config: enabled tool(s) 90 for this workspace
config: imported crew 'UCMV — Generate Pipeline Config (API-Direct)'
config: started as 4f0c…
config: RUNNING
config: COMPLETED
config: COMPLETED — 3 file(s) in /path/to/my-project/out/config

config           COMPLETED              4f0c…
Output: /path/to/my-project/out
```

The command ends with one of four exit codes:

| Exit code | Meaning |
|---|---|
| `0` | Every named run succeeded |
| `1` | A run was attempted and did not succeed (`FAILED`, `ERROR`, `NOT_STARTED`, `TIMED_OUT` and similar). `NOT_STARTED` is a run that could not start: an unreadable secret, a credential too short to use, a sign-in that fails while a remote run starts, or a refused import |
| `2` | The configuration cannot be used, or a run was `REFUSED`. A problem found before any run is attempted (a blocking finding, a Databricks profile that cannot be loaded or signed in to, a data folder that is not usable) starts nothing. With `--json`, standard output holds `{"error": …, "problems": […]}` |
| `130` | You interrupted the command (Ctrl-C, or SIGTERM from a cancelled CI job). The server is asked to stop the run first |

A run succeeds only when it completed, no tool reported an error, and every output file was written. The tools answer a failure as text and the run still ends `COMPLETED`; `kasal run` reads those answers, in the result and for a flow in the traces, and reports the run as `FAILED`. A deploy in which every view was skipped and a generate that produced no real view count as failures too. For the answers it recognises, see [when a run counts as successful](./headless-reference.md#when-a-run-counts-as-successful).

A flow can stop at an approval gate. With `auto_approve: false` (the default) the run ends as `WAITING_FOR_APPROVAL`; on a remote server it keeps waiting there and you can approve it in the UI. With `auto_approve: true` each gate is approved as soon as it is reached.

A run can bring others with it. A deploy run with `dashboard: true` (the scaffold's `deploy`) is followed, when it deploys for real, by the runs `dashboard_report`, `dashboard_mapping` and `dashboard_publish`, so `kasal run config generate deploy` ends with an AI/BI dashboard of the report. They are crews and have no approval gate; a dry-run deploy adds none and prints `deploy: no dashboard — the deploy is a dry run …`. A deploy that creates only part of the views is `FAILED` and the command exits 1, but the dashboard runs still follow it, built from the views it created (`out/deploy/.failed/deployed_views.json`, given to them for this command only; `out/deploy/` keeps its last good outputs); `coverage.md` and the dashboard line name the views that were not deployed and why. With no view created, or a deploy that timed out before it answered, they are skipped with `deploy: no dashboard — …` ([details](./powerbi/03-migration-without-the-ui.md#build-the-dashboard-in-the-same-command)). `kasal validate` checks the runs a command would execute, these included, and its `OK:` line names them. The dashboard is named at the end of the output:

```text
config           COMPLETED              7a1c…
generate         COMPLETED              7a1d…
deploy           COMPLETED              7a1e…
dashboard_report COMPLETED              7a1f…
dashboard_mapping COMPLETED              7a20…
dashboard_publish COMPLETED              7a21…
Dashboard: 'Migrated Power BI report' at /Workspace/Shared/Migrated Power BI report.lvdash.json — https://<workspace-host>/sql/dashboardsv3/… (14 visual(s), 85.7 % rebuilt: 12 mapped, 2 unmapped); coverage: /path/to/my-project/out/dashboard_publish/coverage.md
Output: /path/to/my-project/out
```

With `--json` the same is under `dashboard` of the run that created it: `display_name`, `path`, `url`, `status`, `published`, `visuals`, `rebuilt_share`, `by_status` and `coverage_file`. For the steps and what a partly mapped report gives, see [build the dashboard in the same command](./powerbi/03-migration-without-the-ui.md#build-the-dashboard-in-the-same-command).

## Run a list of models

A model list runs the same runs once per model, each with its own variables and its own output folder. Put the list under `models` in `kasal.yml`, or in a CSV or YAML file:

```bash
kasal run config generate --models models.csv        # every model of the list
kasal run config generate --models models.csv --resume   # only what did not succeed last time
kasal run config generate --models models.csv --parallel 4 --allow-host kasal.example.com --replace
```

- **Each model writes to `<output_dir>/<run>/<model>/`**, and a file one run hands to the next stays inside the model.
- **The command carries on after a model that fails.** `--fail-fast` stops at the first failure instead. Without a model list, stopping is the default and `--keep-going` carries on.
- **A summary is written and printed.** `<output_dir>/<run>/summary.md` and `summary.json` have one row per model: status, the numbers the tools reported, time and error. A row of a run that created a dashboard also names it (`dashboard` in the JSON, a `Dashboards:` list below the table). The exit code is `0` only when every model succeeded.
- **`--parallel N` needs a deployed Kasal.** In-process the models run one after another, because the data directory serves one run at a time; `--parallel 2` is refused there. The cap is 8: every run calls Power BI, which throttles callers, and the Power BI tools retry a throttled call themselves.
- **Each model has crews of its own on the server**, saved as `<crew name> [<model>]`. They are kept and updated in place by the next command, which on a deployed server needs `--replace`.

For the keys of a list, the summary fields and the resume rule, see [model lists](./headless-reference.md#model-lists). For a worked example, see [migrate many models with one command](./powerbi/03-migration-without-the-ui.md#migrate-many-models-with-one-command).

## Read the output

Each run writes to `<output_dir>/<run name>/`. The outputs there are those of the last run of that name that **succeeded** (completed, no tool error, every file written). A run that did not succeed (`FAILED`, `ERROR`, `TIMED_OUT`, `STOPPED`, `WAITING_FOR_APPROVAL`) leaves them as they were: `${output:...}` keeps reading them, and `--resume` does not count that run as done. The failed run's own files are kept apart in `<output_dir>/<run name>/.failed/` (its `result.json`, `traces.jsonl` and any partial files), and the command prints where. `.failed/` holds the latest failed run only; a successful run removes it. Every run that reads `${output:RUN/FILE}` (or a model's own output in a model list) from a folder whose last run failed is warned, and still runs: `warning: config: the last run failed at 2026-12-15 07:11 CET (DatasetExecuteQueriesError: Failed to open the MSOLAP connection); using the outputs of 2026-12-14 11:34 CET — run it again to replace them`. The times are local, with the zone. The reason is the first tool error of the failed run, else its own error; the generic `Crew execution completed` of a crew that ran to its end is never given as the reason. A failed run's `result.json` keeps the server's `status` (`COMPLETED` when only a tool failed) and then also says `outcome: FAILED` with `outcome_reason`. `kasal validate` shows the same warning, without making the file blocking. A run that could not start (`NOT_STARTED`), for example because a secret cannot be read or the server refused the import, changes nothing. Only files this command writes are replaced; anything else you put in the folder stays. Only the files a run produced exist:

| File | Content |
|---|---|
| `result.json` | The run: id, status, error and result, plus the lists `tool_errors`, `skipped`, `unavailable` and `redactions` |
| `traces.jsonl` | One trace event per line |
| `pipeline_config.json` | The proposed pipeline configuration (a configuration run) |
| `measures.json`, `mquery.json`, `relationships.json`, `visual_usage_index.json`, `implicit_column_measures.json`, `report_scope.json` | What the configuration run read from the Power BI model, for the generate run |
| `metric_views/<view>.yml` | One metric view definition per view |
| `sql/<view>.sql` | The statement that deploys that view |
| `metric_views.json` | The metric view definitions as one object, the form the deployer takes |
| `deployed_views.json` | The views a real deploy created, with their full names and definitions (a deploy run; not written for a dry run) |
| `report_references.json` | The report's pages and visuals, as the Power BI Report References Tool read them (`dashboard_report`) |
| `visual_mappings.json` | Each visual and the metric view it maps to; `ucmv_view` is null for one that maps to none (`dashboard_mapping`) |
| `dashboard.json` | The dashboard: id, URL, name, workspace path, and the coverage per visual and page (`dashboard_publish`) |
| `coverage.md` | The coverage report: every visual of the report and what became of it, with the reason for each one left out (`dashboard_publish`) |

For the complete list and the rules about credentials in output files, see [output files](./headless-reference.md#output-files). A metric view run with `enable_reconciliation` also writes `review.csv` (one row per measure, with its status against the bar). Its fields and statuses are explained in [The reconciliation loop](./powerbi/tool-86-uc-metric-view-generator.md#the-reconciliation-loop-comparing-with-power-bi), with a worked reconcile run.

A later run reads a file an earlier run wrote with an `${output:RUN/FILE}` reference. This is how the scaffold links its runs: `generate` reads `${output:config/pipeline_config.json}` and the six files beside it, `deploy` reads `${output:generate/metric_views.json}`, `dashboard_mapping` reads `${output:deploy/deployed_views.json}` and `${output:dashboard_report/report_references.json}`, and `dashboard_publish` reads `${output:dashboard_mapping/visual_mappings.json}`. The reference follows `--out`.

Feed `generate` from `config`, as the scaffold does. The six files hold the model as the configuration run read it, with the DAX of every measure. Without them the generator reads the model again through the Power BI API, where many measures come back as a bare column name, and fewer measures are translated.

A file a run writes is replaced by the next run of the same name: `out/config/pipeline_config.json` is written again by every `kasal run config`. To review and edit a result before the next step, copy it to a file of your own and read that with `${file:…}`. For a worked example, see [Power BI to metric views without the UI](./powerbi/03-migration-without-the-ui.md#review-the-pipeline-config).

## Run your own crew or flow

1. Export the crew or flow from the UI and put the JSON file in `crews/` or `flows/`. Within one crew, every agent and every task needs a name of its own. A file can be at most 5 MB.
2. Add a run to `kasal.yml` that names the file under `definition`.
3. Under `tool_configs`, give each tool its options, keyed by the tool's title or its id. The options are merged into every agent and task that lists the tool; options the file already has and you do not name are kept.
4. For a flow, list the crew files it is built from under `crews`. A crew file is matched to a crew node of the flow by its id, or failing that by its name.
5. Run `kasal validate`. For what it reports, see [what validate checks](./headless-reference.md#what-validate-checks). A crew that executes code, or a run that puts an environment variable or a local file into `inputs`, is refused until you pass `--trust`.

This run definition starts a crew and fills one tool:

```yaml
runs:
  report:
    definition: crews/my_crew.json
    inputs:
      topic: sales            # fills {topic} in the agent and task text
    tool_configs:
      My Tool Title:
        api_key: ${secret:my_api_key}
        region: ${var:region}
```

Each agent runs on the model saved on it in the crew file (`llm`). The `model` key of `kasal.yml` does not change that: it sets the run-level model, which is recorded on the run and used as the manager model of a hierarchical crew that saved none. To change an agent's model, edit the crew file.

## Run in CI

Use a service principal: set `databricks.auth: env` in `kasal.yml` and supply its credentials as environment variables. With `auth: env` the secret scope is read with the same service principal, so the job needs no CLI profile. Alternatively, supply a secret directly as `KASAL_SECRET_<NAME>`.

This GitHub Actions job runs one crew and keeps its output:

```yaml
jobs:
  kasal-run:
    runs-on: ubuntu-24.04
    env:
      DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
      DATABRICKS_CLIENT_ID: ${{ secrets.DATABRICKS_CLIENT_ID }}
      DATABRICKS_CLIENT_SECRET: ${{ secrets.DATABRICKS_CLIENT_SECRET }}
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: '3.11'
      - run: pip install kasal==<version>
      - run: kasal validate --check-secrets
      - run: kasal run config --json > kasal-result.json
      - uses: actions/upload-artifact@v4
        if: always()
        with:
          name: kasal-output
          path: |
            out/
            kasal-result.json
```

The job fails when a run does not succeed, because `kasal run` then exits with code 1. A cancelled job sends SIGTERM, and `kasal run` asks the server to stop the run before it exits. `.kasal/` is created in the checkout and discarded with the runner, so every CI run starts from an empty database.

## Troubleshoot a run

Add `--verbose` to see the full error and, for an in-process run, the app's own log on the terminal. The log files under `<data_dir>/logs` are complete either way. Neither `--verbose` output nor the log files are masked: they can show credentials, so keep `--verbose` out of a shared CI log.

| Symptom | Cause | Fix |
|---|---|---|
| `FAILED — Failed to prepare crew for …` | The API error is generic; the reason is in the log | Read the file the message names: `<data_dir>/logs/crew.log` for a crew, `flow.log` for a flow. The usual reason is no Databricks credential |
| `FAILED — the run completed but a tool reported an error: …` | A tool answered a failure as text | Read the message and `tool_errors` in `result.json`. The message is the first failure in run order; in a flow, a later step that ran on nothing can fail too, and its error is listed after it |
| `FAILED — … file(s) were not written because they contain a credential` | A tool echoed a value it was given into a metric view | Do not use the remaining files as a complete result; find out why the tool wrote the value |
| The log says a model was not found | A crew file of your own names a model that is not in this installation's model catalog | Set `llm` on the agent in the crew file to a model the catalog has |
| `refused — … already saved on the server — nothing was changed` | A crew or flow of that name is already saved on the server | Pass `--replace`, or rename yours |
| `refused — the run needs tool(s) that are not enabled on the server: …` | The tools are not enabled for your workspace there | Pass `--enable-tools` if you are an admin, or have them enabled in the UI |
| `server.url sends this run, its credentials included, to <host>` | The host was not confirmed on the command line | If it is your Kasal, pass `--allow-host <host>` |
| `… — pass --trust if you wrote or reviewed this file` | The file does something only a trusted file should | Read the finding; pass `--trust` only for a file you wrote or reviewed |
| `another kasal run is using <dir>` | A second command on the same data directory | Wait for the first, or give this project another `server.data_dir` |
| `<dir> is a symbolic link — output is only written into a real folder` | The run's output folder is a link | Remove the link or choose another `output_dir` |
| `ERROR — … could not read back …` | The run completed and its record, stored results or traces could not be read | Check the connection and run again; do not use the output as complete |
| A sign-in error naming the profile | The CLI profile has no valid login. Before the first run it is exit 2; a remote run that fails to sign in while it starts is `NOT_STARTED`, exit 1 | `databricks auth login --profile <name>` |
| `<name> (…): the credential is shorter than 4 characters` | A `${secret:…}` of a run is shorter than four characters: exit 1 under `run` (`NOT_STARTED`). A `${env:…}` whose name reads as a credential, or a credential typed into `tool_configs`, is found by `validate`: exit 2 | Write the whole value, or a `${secret:NAME}` reference |
| `cannot read key '<key>' of secret scope '<scope>'` | The key or scope does not exist, or you may not read it | `databricks secrets list-secrets <scope>`; check `secrets.keys` |
| `Kasal answered 401` (remote) | The token was not accepted | Sign in again; check that the credentials belong to the workspace that hosts the app |
| `Kasal answered 403` (remote) | Your role on that server may not create or run crews | Ask for the editor or admin role in that workspace |
| `WAITING_FOR_APPROVAL` | The flow reached an approval gate | Set `auto_approve: true` for the run, or approve it in the UI of the remote server |
| `TIMED_OUT` | The run passed `timeout_minutes`; the message says whether the server stopped it | Raise `timeout_minutes` for the run |
| A sign-in error or `Invalid Token` late in an in-process `profile` run | The CLI sign-in has ended (its refresh token is past its lifetime), or the profile was signed out during the run. A run renews the access token, not the CLI sign-in | `databricks auth login --profile <name>`, then run again; or use `databricks.auth: env` with a service principal |
| `UNRESOLVED_COLUMN` on deploy: a metric view is refused because a column it reads does not exist | A Power Query renames or filters the column, so the warehouse table has another name, and the view reads the raw table (`read_from_source_layer` is off, the default of `generate`; the scaffold's `pipeline` run turns it on) | Turn read mode on in a reviewed copy of the pipeline config, and run `generate` with that copy: `deploy` then creates the source layer from `out/generate/source_layer_ddl.json` (a view it could not create is named as `source_layer_failed` on the metric views that read it): see [settings that decide the result](./powerbi/03-migration-without-the-ui.md#settings-that-decide-the-result-the-source-layer) |

The table below is keyed by the text the command prints. Exit code 2 means nothing was started; exit code 1 means a run was started or attempted and did not succeed. The rows come from the commands' own messages; a line shown as `…` holds a name of your project.

| Printed text | Exit | Cause | Fix |
|---|---|---|---|
| `kasal: unknown command 'runn' — the commands are serve, init, validate, run (see kasal --help)` | 2 | The first word is a typo | Use one of the four commands; `kasal --help` lists them |
| `kasal run: error: the following arguments are required: RUN` | 2 | `kasal run` with no run name | Name the run: `kasal run config` |
| `settings: …/kasal.yml: no run named 'X' (runs in the file: …)` | 2 | The name is not a run of `kasal.yml` | Use one of the names the message lists |
| `kasal: …/kasal.yml: srever is not a known setting` | 2 | A key that is not in the [reference](./headless-reference.md#settings-file), here a typo of `server` | Correct the key; the file is read strictly |
| `kasal: …/kasal.yml: cannot be read (FileNotFoundError)` | 2 | The settings file is not where the command looks | Run from the project folder, or pass `-f FILE` |
| `kasal: N problem(s) in …/kasal.yml; nothing was started` | 2 | One or more blocking findings; each is printed above it as `<run>: …` | Fix each finding. The findings are listed under [what validate checks](./headless-reference.md#what-validate-checks) |
| `<run>: <file>, … do not exist yet — run 'config' first: kasal run config generate` | 2 | `generate` or `deploy` on its own, before the files of `config` or `generate` were written | Run the earlier step first, or name both in one command |
| `<run>: 'Metric View Deployer' would create the views (dry_run is not true) and warehouse_id is empty` | 2 | A real deploy without a warehouse | Set `warehouse_id` under `variables`, or keep `dry_run: true` |
| `kasal: Databricks profile 'DEFAULT' could not be loaded (ValueError)` | 2 | The CLI profile named in `databricks.profile` (default `DEFAULT`) does not exist on this machine, or `DATABRICKS_CONFIG_FILE` points elsewhere | `databricks auth login --host https://<workspace-host> --profile <name>`, then set `databricks.profile` to that name |
| `config: not started — cannot read key 'tenant-id' of secret scope 'powerbi' with profile 'DEFAULT' (ValueError)` | 1 | The profile loads, but the key cannot be read; `--json` shows it as `NOT_STARTED`. `kasal validate --check-secrets` reports the same key with exit 2 | Check `databricks secrets list-secrets powerbi --profile <name>`, store the missing key, or set `KASAL_SECRET_<NAME>` |
| `--parallel 2 needs a deployed Kasal (server.url): …` | 2 | `--parallel` above 1 without `server.url` | Leave `--parallel` out, or name a deployed server |
| `--parallel 9 is more than the 8 models that may run at once` | 2 | The cap is 8 | Use 8 or fewer |
| `server.url sends this run, its credentials included, to <host> — … --allow-host <host>` | 2 | A server that is not on this machine was not confirmed | Pass `--allow-host <host>` if it is your Kasal |
| `the server address must use https (http is for localhost only)` | 2 | `http://` to a host other than `localhost`. `kasal validate` and `kasal run` refuse it before anything starts | Use `https://` |
| `settings: warning: variables.workspace_id is still the example id 00000000-…` | 0 | The scaffold's placeholder ids are still in `kasal.yml` (a warning, not a block) | Replace each `00000000-…` value with the real id |
| `warning: <run>: …` | 0 (or 1 with `degraded`) | A tool flagged something; see [warnings and a partial read](./headless-reference.md#warnings-and-a-partial-read) | Read the warning in `result.json` (`tool_warnings`) |

## Limits

- **One run per data directory at a time.** An in-process run holds its data directory exclusively. A model list therefore runs its models one after another in-process; `--parallel` needs a deployed Kasal.
- **A model list leaves one crew per model on the server.** They are updated in place by the next command and not removed; delete them in the UI when they are no longer needed.
- **A profile run cannot renew the CLI sign-in.** It renews the access token only. See [sign in to Databricks](#sign-in-to-databricks).
- **Tool errors are found only in JSON answers.** A failure a tool reports is recognised when its answer reaches the run's result as JSON. An agent that rewrites the answer in its own words hides it, and the run then counts as successful.
- **The run-level model does not replace an agent's model.** Edit `llm` in the crew file.
- **Names must be unique within a crew.** Two agents or two tasks with the same name are refused, because the server keys a run by name.
- **Size limits.** A crew or flow file and the content of a `${file:…}` or `${output:…}` can be at most 5 MB; `kasal.yml` at most 1 MB.
- **Chat is not covered.** Headless runs start crews and flows; there is no command for a chat session.
- **Windows and Databricks job or notebook compute are untested.** For more information, see [installing Kasal with pip](./PIP_PACKAGE.md#install-on-databricks-compute).

## Verification status

As of 2026-12-07, two things were run against the real backend: the app in-process without credentials, and a Kasal server on `localhost` with a Databricks sign-in for the model calls, driven by `kasal run` in remote mode (`server.url: http://127.0.0.1:<port>`).

The workload on the server was the UC Metric View Generator in its JSON mode on the two benchmark models (`src/backend/tests/benchmark/models/`), with `use_llm_fallback: false`: a list of five models, four that succeed and one whose `measures.json` is not valid JSON. No Power BI was involved.

Verified in-process, without credentials:

| Part | Result |
|---|---|
| Start and shutdown on an empty data directory | Works |
| Enabling tools on a fresh installation | Works |
| Importing a crew, and importing it again in place | The crew and task ids stay the same, also with a renamed agent and with settings the file dropped |
| Looking up existing crews and flows by name, and missing tools (`find_existing`, `missing_tools`) | Both answer correctly |
| Starting a saved crew by id | The run starts and is recorded against the crew |
| Importing a flow with four crews | Every crew and task id resolves to an imported row |
| Starting a flow | The run starts |
| A failing run | Ends as `FAILED` with the cause in `crew.log` or `flow.log` |
| The wheel | Builds, installs into a clean environment, and `kasal init` and `kasal validate` run from it |

Verified against the server on `localhost`, with model calls:

| Part | Result |
|---|---|
| The remote client path | Sign-in token sent per request, crews imported, runs started, waited for and read back over HTTP |
| `--enable-tools` | Without it the first command is `REFUSED` for every model, names the tool and exits with 2; with it the tool is enabled once and the runs start |
| A list of five models | 4 `COMPLETED` and 1 `FAILED` with the tool's reason in `summary.md` and `summary.json`; exit code 1; one folder per model; one crew per model on the server (`<crew name> [<model>]`), each holding its own values |
| Tool-error detection on a real answer | The generator answered `{"error": "Invalid JSON input: …"}`, the run ended `COMPLETED` on the server and `FAILED` here |
| The metric view files of a real result | `metric_views/*.yml`, `sql/*.sql`, `metric_views.json`, `mappings/` and `report.md` written from the generator's answer |
| `result_as_answer: true` | The run's result is the tool's whole answer (on the generator crew) |
| Without `--replace` | Every model `REFUSED`, exit code 2, the message names the flag; the crews on the server, the model folders and the summary files are unchanged |
| With `--replace` | The same five crews, with the same crew, agent and task ids |
| `--resume` | Runs only the failed model; once its file is fixed that model succeeds and the exit code is 0. After a refused command it still runs only the failed model |
| `--parallel 2` and `--parallel 4` | All five models finish, the summary is complete, and each model's files are identical to those of the sequential run; no model's values are in another's crew or folder. Wall time for the list: 101 s sequential, 61 s with 2, 41 s with 4 |
| `--parallel 9`, and `--parallel 2` in-process | Refused before anything starts, exit code 2 |
| The same list in-process, with credentials | Runs one model after another: 4 `COMPLETED`, 1 `FAILED` |
| `--fail-fast` on the list | Stops after the failed model; the models after it are listed as not run |
| `kasal run a b` without a list | Stops at the first failure; the second run is `SKIPPED` |
| SIGTERM and Ctrl-C during `--parallel` | Every run in flight is asked to stop and is `STOPPED` on the server; exit code 130; the summary lists those models as `STOPPED` |
| A credential under `${secret:…}` | A value the tool does not echo is in no output file, no summary and no line the command prints. A value the tool does echo (used as the schema name) keeps the two SQL files from being written, is masked in `result.json` and `traces.jsonl`, and the run is `FAILED` |
| The numbers of the summary | `measures_translated` and `measures_untranslated` are filled from the generator's `stats`. The other three are empty for a generate run: nothing was deployed or compared |

Two findings from these runs that are not fixed:

- **The translated count is not the number of measures in the views.** `stats.<table>.translated` counts measures before the generator drops those it will not write. For the `example_sales` model the summary says 10 translated and 1 untranslated, while the views hold 8 measures and the same answer lists 2 more as not written (`specs_summary`, `untranslatable_items`).
- **A model's own input files have no reference.** `${file:…}` takes a fixed path, so a model list cannot read a different local file per model. The runs above read their inputs through `${output:config/…}`, from files placed in `<output_dir>/config/<model>/`, where a config run would have written them.

These parts are covered by unit tests only and were not verified against real systems:

| Part | Why it matters |
|---|---|
| A server deployed as a Databricks App, behind the Apps proxy | The sign-in through the proxy, `--allow-host`, and the identity the proxy passes on are tested with fakes. The server above ran with `LOCAL_DEV_AUTH`, which accepts any request |
| Any run with real Power BI credentials | No config run, deploy or reconciliation has completed with this command |
| The hand-off between the crews of a flow | It needs a completing flow run |
| Approval gates and `auto_approve` | They need a flow that reaches a gate |
| The six hand-off files of the config run | Tested with an answer built from the tool's return shape. `generate` reading them was run for real, from files put in place by hand |
| The summary numbers of a deploy and a reconciliation | The field names are taken from the tools' code (`summary.deployed`, `overall`), not from live answers |
| `--parallel` with Power BI | How Power BI throttles eight runs at once was not measured; the runs above called no Power BI |
| `use_llm_fallback: true` in a model list | Not run with this command |
| Windows | Never run |

## Related

- [Headless reference](./headless-reference.md): every command option, `kasal.yml` key, reference kind, output file and the Python API.
- [Power BI to metric views without the UI](./powerbi/03-migration-without-the-ui.md): the scaffold's runs, step by step.
- [Installing Kasal with pip](./PIP_PACKAGE.md): install, upgrade and what the wheel contains.
- [Example crews and flows](./examples/README.md): the JSON files `kasal init` copies.
- [API endpoints reference](./api_endpoints.md#run-a-saved-crew-by-id): the route a headless crew run starts with.

Back to the [documentation hub](./README.md).

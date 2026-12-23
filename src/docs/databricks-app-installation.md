# Databricks Apps installation

Kasal reads infrastructure from the Databricks App's assigned resources. In a
hosted installation, users do not need to enter a warehouse ID, configure
Lakebase, or enable MLflow in Kasal. Local development remains opt-in.

## Select resources before deployment

The supported Marketplace requirements are in `src/manifest.yaml` and their
runtime bindings are in `src/app.yaml`.

| Resource key | Select | Permission |
| --- | --- | --- |
| `sql-warehouse` | SQL warehouse for trace queries and SQL operations | Can use |
| `volume` | Existing UC volume for generated files; its parent catalog/schema is used for new trace tables | Can read and write |
| `serving-endpoint` | Ready, chat-capable **Model serving endpoint** supporting tool calls (not a Unity Gateway model service) | Can query |
| `postgres` (optional) | Lakebase project, branch and database | Can connect and create |

**Without `postgres`**, Kasal starts on the app container's SQLite file and logs
a warning. That file is not guaranteed to survive a restart or redeploy, so use
it for trials only. To make the resource mandatory, uncomment
`KASAL_REQUIRE_LAKEBASE_RESOURCE` in `src/app.yaml`: `src/deploy.py` then
refuses to deploy without it, and the app refuses to start.

**Lakebase Marketplace limitation:** the public AppManifest schema currently
has no database/postgres `resource_specs` field. Attach a native **Database**
resource with the key `postgres` (the name the Apps UI gives it) in Databricks
App resources before deployment. Do not
add an unsupported manifest field. Attach exactly one database: Databricks
injects `PGHOST`, `PGDATABASE`, `PGUSER` and `PGPORT` for the first database only.
New installations should use Lakebase Autoscaling. Keep an existing
Provisioned resource's type when upgrading it.

The selected database and branch are used as supplied. Kasal does not guess a
production branch or create a replacement SQLite database if Lakebase fails.
Existing data is not automatically migrated when changing the assigned database.
To upgrade an app installed at v1.3.0, see
[Upgrading from v1.3.0](./upgrading-from-v1-3-0.md).

## Startup and fresh databases

The frontend build and backend startup are separate steps. For Git/Marketplace
source deployments, `src/package.json` builds the frontend; `src/app.yaml` then
starts `python entrypoint.py`. The deployment script also ships that entrypoint
and command. The entrypoint serves the backend's original FastAPI application,
including its startup lifecycle, middleware, and shutdown handlers.

Before accepting requests, Kasal creates the application tables in the assigned
Lakebase database, applies schema updates, initializes memory tables, and awaits
seeding. Startup verifies that
models, prompt templates, and tools have persisted defaults. A database setup
failure stops startup instead of serving an application with missing tables.
Redeploying runs the non-destructive initialization again.

Kasal attempts to enable pgvector if absent. If the app principal cannot install
it, complete the owner preparation below; Kasal does not grant itself additional
permissions. Missing `users` tables can prevent personal teamspace allocation:
fix database startup first rather than changing a user's permissions.

## Adding members before their first visit

In teamspace configuration, select existing Kasal users or enter email addresses
in **Add User**. Users do not need to open Kasal first. Membership is assigned to
the supplied email and becomes available when that identity signs in. This does
not send an invitation or grant access to the Databricks app itself.

Teamspace member suggestions contain existing Kasal users. System administrators
can also use **Configuration → System administration → People → Add person**
to search the Databricks workspace directory or add someone by sign-in email.
In hosted Apps, directory search uses the app service principal, which needs
permission to read workspace users through SCIM. Adding someone by email does
not require directory access.

If search fails after deployment, copy the full error from the Add person dialog.
It includes a diagnostic reference such as `DIR-v3/123456abcdef`, the failed step,
the upstream HTTP status when available, and whether app or configured credentials
were selected. Search the app logs for that same reference or `User directory`.
`authentication` means credentials could not be obtained; `directory_request`
means the workspace directory request failed; `directory_response` means the
response could not be read. `HTTP=unavailable` means no upstream HTTP status was
available, rather than an inferred permission denial. Search text, tokens, and
raw remote response bodies are excluded from these diagnostics.

Each completed search also logs `User directory search completed` with counts:
`received` is the number of matching records Databricks returned, `returned` is
the number of usable people Kasal can display, and `inactive` / `unusable` count
records excluded for inactivity or missing/invalid sign-in identity details.
`received=0` means the workspace API returned no matches for that search; it does
not establish that the Databricks account has no users. Searches cover users
associated with the app's workspace and do not search the entire account or IdP.
Kasal checks up to five filtered pages to find 20 usable people. When matching
records exist but none are usable, the dialog explains that condition instead of
reporting no matches. Names and email aliases are never substituted for sign-in
identity when assigning permissions.

Repeated service-principal credential reuse is logged at DEBUG. Actual token
refreshes remain at INFO under `Refreshing service principal OAuth token`.

## Installer preparation

Complete these once with an administrator, before starting Kasal. A CLI deploy
(`src/deploy.py`) does step 1 for you, as the deployer, when
`lakebase.grant_app_access` is on (the default): see
[Lakebase preparation during deploy](#lakebase-preparation-during-deploy).

1. In the selected Lakebase database, enable pgvector as its owner, in
   `public`, where every installation finds it:

   ```sql
   CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public;
   ```

   A plain `CREATE EXTENSION vector` installs into the session's current schema,
   which is not always `public`. To see where it is, and to move it:

   ```sql
   SELECT extnamespace::regnamespace FROM pg_extension WHERE extname = 'vector';
   ALTER EXTENSION vector SET SCHEMA public;  -- as the extension's owner
   ```

   An app that owns the extension (it installed it) and the database moves it
   to `public` by itself at startup: only an extension's owner may move it.
   Otherwise Kasal uses pgvector wherever it is, as long as the app may use that
   schema. If it may not, startup stops and names both fixes: move the
   extension, or grant the app `USAGE` on its schema.

   The app's resource grant permits schemas and tables, but does not grant the
   superuser capability required to install this extension. Kasal creates its
   schema, application tables and memory tables at startup. Knowledge embeddings
   use the same database; raw uploads are temporary and are deleted after ingestion.

   That is the only database preparation. The app needs **Can connect and
   create** on the database and nothing more: no `databricks_superuser`, no
   `CREATEDB`, `CREATEROLE` or `BYPASSRLS`, and no privileges on `public`. See
   [Database schema](#database-schema).

2. Use a volume in a private Unity Catalog schema. Kasal derives the trace
   namespace from its path: `/Volumes/catalog/schema/volume` supplies `catalog`
   and `schema`. Grant the app principal `USE CATALOG`, `USE SCHEMA` and
   `CREATE TABLE`, plus explicit `SELECT` and `MODIFY` on that schema so its
   trace tables inherit the privileges required by MLflow UC trace storage.
   Avoid broad inherited read grants to other users. The volume resource's
   read/write grant does not supply these table privileges.

There is no experiment to create or attach during installation. Kasal provisions
a stable experiment and trace tables for each personal space/teamspace when it
first uses tracing. This runs as the app service principal and requires the
permissions above; the app does not grant itself privileges.

Encryption keys are managed automatically. On first startup Kasal creates a
private Databricks secret scope using the app service principal and persists
both its RSA keys and Fernet key there. Redeployment restores the same keys;
users do not create an encryption key or attach a Secret resource. Existing
explicit keys, old `encryption-key` resource bindings, and available local RSA
keys are retained when initializing the private scope. Keys that were already
lost before an upgrade cannot be recovered automatically.

Reuse applies to redeploying the same app with its existing service principal
and secret scope. Deleting and recreating the app changes that identity; migrate
the encryption material before reusing an existing database with a new app.

The app must be allowed to create/manage its own secret scope. If workspace
policy prevents this, startup reports that permission problem and does not
substitute an ephemeral key. Key material is never stored in the output volume
or application database.

### Deploy from Git with the CLI

`src/deploy.py` deploys from the Git repository; it builds and uploads nothing.
Databricks Apps clones the repository and deploys `src/` from a branch, tag or
commit, so only pushed commits are deployed. The app is defined in a config file:

```bash
cp src/deploy.config.example.yaml src/deploy.config.yaml    # gitignored
# or capture an app you already configured in the Apps UI:
python src/deploy.py --profile <PROFILE> --init-config <app> > src/deploy.config.yaml

python src/deploy.py --profile <PROFILE> --dry-run           # show the plan
python src/deploy.py --profile <PROFILE>                     # current branch
python src/deploy.py --profile <PROFILE> --tag <tag>         # or --branch / --commit
```

The config's `app:` section uses the Apps API shape: Git repository, resources,
user API scopes, compute size and instances, and telemetry. `${VAR}` values are
read from the environment. When `git_repository` is omitted, the checkout's `origin`
remote is used; when `user_api_scopes` is omitted, the list in `src/manifest.yaml` is
used. The script creates a missing app. For an existing app it updates only the
fields that the config declares and that differ, so settings made in the Apps UI and
left out of the config are kept. It validates the resource keys against
`src/app.yaml` before changing anything, then deploys and starts the app.
Marketplace declares the three supported resource requirements; the native Lakebase
attachment remains a separate step until that manifest schema supports it.

### Lakebase preparation during deploy

When the app has a `postgres` resource, the deploy prepares its database as **you**
(the deployer, normally the Lakebase project owner; you need a Postgres role on the
branch). The config's `lakebase:` section controls it:

```yaml
lakebase:
  create_database: false   # true: create the resource's database if the branch lacks it
  grant_app_access: true   # app role, CONNECT + CREATE, pgvector
  shared: true             # share schema kasal_shared with the other apps, as role kasal_owner
```

- `create_database: true` creates the database named by the resource
  (`.../databases/<id>`; 4-63 lowercase letters, digits and hyphens) **before** the
  app is created or updated, owned by your role. It is not owned by the app: the
  app's service principal changes when the app is recreated, and objects owned by
  an orphaned principal cannot be altered. With `false`, a missing database stops
  the deploy before anything changes.
- `grant_app_access: true` runs **after** the app is created or updated, when its
  service principal exists. It creates the principal's Postgres role if the
  resource attach did not. It grants `CONNECT` and `CREATE` on the database where
  missing. It installs pgvector `WITH SCHEMA public` if absent, and grants `USAGE`
  on the schema pgvector lives in. That is what Kasal's startup checks for and
  nothing more: no `databricks_superuser`. If you may not install pgvector, the
  deploy warns with the statement a superuser must run.
- `shared: true` (the default) sets up the shared owner role, see
  [Several apps, one schema](#several-apps-one-schema). With `false` the deploy
  leaves the role alone; the app still uses `kasal_shared` unless
  `KASAL_DB_OWNER_ROLE` is empty. It does not switch an app back to its earlier
  schema; see [Database schema](#database-schema).

Every step is idempotent and runs on every deploy; `--dry-run` reports the plan
without changing anything.

## Database schema

By default every Kasal app on a Lakebase database uses **one** schema,
`kasal_shared`, so several apps (or one app scaled out, or an app deleted and
re-created) see the same chat history, crews and settings.

PostgreSQL lets only an object's owner alter it, and each app connects as its
own service principal. Apps therefore share the schema by acting as one
`NOLOGIN` role, `kasal_owner`; see [Several apps, one schema](#several-apps-one-schema).

- **Upgrading:** an installation that already owns the `kasal` schema, or the
  `kasal_<16 hex characters>` schema an earlier release gave each installation,
  keeps using it, with its data, until it acts as `kasal_owner`. If `kasal`
  belongs to another identity, the installation leaves it untouched and logs who
  owns it.
- **A schema of its own:** set `KASAL_DB_OWNER_ROLE` to an empty value. The app
  then builds in `kasal_<16 hex characters>`, named after its workspace and its
  service principal, and owns everything in it. That needs no setup, but a
  re-created app (a new service principal) starts on a new, empty schema.
- **A fixed name:** set `KASAL_DB_SCHEMA` (a lower-case identifier) to choose
  the schema. Startup refuses, with the fix in the message, a schema owned by a
  role this app cannot act as, and a database where it may not create schemas.
- **Back to the schema used before sharing:** set `KASAL_DB_SCHEMA` to that
  schema's name (usually `kasal`) and keep `KASAL_DB_OWNER_ROLE` as it is. The
  switch to sharing handed that schema to `kasal_owner` too, so the app still
  acts as that role and serves the earlier data; `kasal_shared` stays as it was.
  Neither `lakebase.shared: false` (it only stops the deploy from setting up the
  role) nor an empty `KASAL_DB_OWNER_ROLE` (that builds a new, empty
  `kasal_<16 hex characters>`) goes back. `src/deploy.py` does not pass
  environment variables, so set the variable in `app.yaml`. Checked on a
  deployed app on 2026-12-15: no rows lost in either schema.
- **Outside Databricks Apps** the schema is `kasal`, as before.

### Several apps, one schema

Each app connects as its own service principal and then acts as `kasal_owner`
(`SET ROLE` on every connection, including crew and flow subprocesses). Every
table, including those created at runtime, is then owned by that role, so any
of the apps can add a column during an upgrade, and none of them owns data that
would be stranded if the app were deleted.

Startup chooses the mode by itself:

- The role exists and the app's role may act as it: the app uses `kasal_shared`
  as `kasal_owner`. Anything the app still owns in the database (for example
  `kasal_shared`, built before the role existed) is first handed to the role
  (`REASSIGN OWNED`), so the app keeps its data and the others can alter it.
- No `kasal_owner` role on the database (an app deployed from the Databricks
  UI, say): the app builds `kasal_shared` as its own role. Its replicas share it;
  another app on the database stops at startup and says how to share. A single
  installation needs no setup.
- The role exists but the app's role is not a member: startup stops and logs
  the `GRANT` that fixes it, rather than starting on a schema the others cannot
  alter.

`src/deploy.py` sets all of this up (`lakebase.shared`, the default), including
turning `CREATEROLE` on for your role for the one statement and off again. By
hand, as an administrator with `CREATEROLE` (the Lakebase project owner can
enable it on their role), once per database and then once per app:

```sql
CREATE ROLE kasal_owner NOLOGIN;
-- if no app created kasal_shared yet:
CREATE SCHEMA kasal_shared AUTHORIZATION kasal_owner;
-- only if pgvector is not in public:
GRANT USAGE ON SCHEMA <pgvector schema> TO kasal_owner;
-- per app, with the app's service principal client ID:
GRANT kasal_owner TO "<app client id>" WITH INHERIT TRUE, SET TRUE;
```

**Who can run that `GRANT`.** On Postgres 16 only a role with the ADMIN
option on `kasal_owner` may grant it, which by default is just the role that
created it (usually the user who ran `src/deploy.py`). `databricks_superuser`
is not enough ("permission denied to grant role"), and Lakebase does not let you
`SET ROLE databricks_superuser`. The creator can share the right once with
`GRANT kasal_owner TO "<admin email>" WITH ADMIN OPTION;`.

**Marketplace installs.** An app installed from the Marketplace never runs
`src/deploy.py`, so it never creates `kasal_owner` and starts fine on a Lakebase
of its own. Point it at a Lakebase where a Git-deployed Kasal already created
the role, and it stops at startup with the `GRANT` above until the role's
creator runs it. Give a Marketplace install its own Lakebase, or plan that
`GRANT`. Not verified yet: uninstalling the Marketplace app and installing it
again on the same Lakebase. The new install gets a new service principal while
the old tables stay owned by the old one.

`KASAL_DB_OWNER_ROLE` names another role, and `KASAL_DB_SCHEMA` another schema.
**Not shared yet:** each app still encrypts stored secrets (API keys, tool
credentials) with its own key, so a secret saved in one app does not decrypt in
another.

## Defaults and isolation

- `serving-endpoint` becomes the server default for Chat and builder prompts,
  including intent classification. Explicit model selections and saved crews
  keep their models. Assigned model endpoints use the app identity granted access
  by the resource; other endpoints retain the usual authentication path. Unknown custom endpoints are registered with conservative
  limits; adjust their model configuration to the endpoint's actual capabilities.
- Memory and knowledge default to `databricks-gte-large-en` (1024 dimensions).
  They use the existing Databricks authentication path, with no embedding
  resource to configure during installation.
- New personal spaces and teamspaces inherit Lakebase memory. Explicit memory
  configurations and disabled settings remain respected.
- MLflow tracing defaults on; paid evaluations remain opt-in. An explicit saved
  tracing opt-out stays off. Kasal creates a stable experiment and UC table
  prefix per personal space or teamspace using the volume's parent catalog/schema.
  Trace destinations are also bound per async request.
- Personal spaces are separate; members of one teamspace share that team's
  scope. UC privileges govern direct Databricks access, so experiment names and
  Kasal filters do not replace a private UC schema and correct grants.
- Generated files go beneath the assigned volume in installation/teamspace
  directories. Volume grants apply to the whole volume, not individual folders;
  avoid granting ordinary users direct access to the whole volume when outputs
  must remain isolated through Kasal.
- Installed connection and storage settings are displayed as managed in
  Configuration. Change assigned infrastructure in Databricks App resources
  and redeploy. Existing traces and files are not moved automatically.

On upgrades, existing per-space experiment names and their saved UC destinations
are reused, even if those tables are outside the volume's schema. Retain the app's
permissions on those existing tables. An old `experiment` resource may be detached;
it is no longer read or required by Kasal.

Hosted detection requires the platform's app name, port, workspace ID and host.
SDK credentials alone do not enable these defaults. The local dev entrypoint
sets `KASAL_DEPLOYMENT_MODE=local`, which explicitly disables installation defaults.

## Conversation tracing

Chat and both builders persist sessions through the same server-side storage
(Lakebase in a configured App installation, SQLite locally). Builder sessions
include encrypted canvas snapshots and their execution history references.
After upgrading, open Kasal in the browser that holds your existing canvases:
they are imported automatically with their conversation IDs preserved. The old
browser entries are removed only after a successful server save. Pending edits
remain in a per-user, per-teamspace browser outbox if a save fails.

Chat, Agent Builder, and Flow Builder attach the originating conversation ID to
MLflow traces. Builder planning calls and subsequent workload executions use that
same ID, so MLflow can group them as a session. Completed plans and run results
include an **MLflow** action when tracing is enabled, linking to the tracing
experiment and the recorded trace when available.

## References

- [Databricks Apps resource environment variables](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/environment-variables)
- [Lakebase App resources and PostgreSQL settings](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/lakebase)
- [Serving endpoint resources](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/model-serving)
- [Unity Catalog volume resources](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/uc-volumes)
- [MLflow trace storage in Unity Catalog](https://docs.databricks.com/aws/en/mlflow3/genai/tracing/trace-unity-catalog)
- [Public AppManifest SDK schema](https://github.com/databricks/databricks-sdk-py/blob/main/databricks/sdk/service/apps.py)

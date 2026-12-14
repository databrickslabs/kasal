# deploy

Deploy Kasal to Databricks Apps from Git. Nothing is built or uploaded locally:
Databricks Apps clones the repository, builds the frontend from `src/package.json`
and starts `src/entrypoint.py`, which installs the locked backend dependencies with
uv. **Only pushed commits are deployed.**

## Execution Flow

1. **Pick the profile.** Run `databricks auth profiles` and ask the user which one
   to use (never auto-select). Every command below takes `--profile <PROFILE>`.

2. **Make sure a config exists** at `src/deploy.config.yaml` (gitignored). If not,
   ask the user which way to create it:
   - From an app already configured in the Apps UI:
     ```bash
     cd ~/workspace/kasal && uv run --project src/backend python src/deploy.py \
       --profile <PROFILE> --init-config <existing-app> > src/deploy.config.yaml
     ```
   - From the template: `cp src/deploy.config.example.yaml src/deploy.config.yaml`,
     then fill in the values or export the `${VAR}`s it references.

3. **Check that the branch is pushed.** Committing or pushing needs the user's
   explicit request; never do either yourself to make a deploy work.

4. **Dry run** and show the user the plan (create vs. update + changed fields, Git
   ref, resources, scopes):
   ```bash
   cd ~/workspace/kasal && uv run --project src/backend python src/deploy.py --profile <PROFILE> --dry-run
   ```

5. **After the user confirms**, deploy:
   ```bash
   cd ~/workspace/kasal && uv run --project src/backend python src/deploy.py --profile <PROFILE>
   ```

## Options

- `--config PATH`: config file (default `src/deploy.config.yaml`)
- `--app-name NAME`: override `app.name` (e.g. a test app)
- `--branch | --tag | --commit`: Git ref (default: the current local branch)
- `--dry-run`: show what would change; change nothing
- `--init-config APP`: print an existing app's settings as a config and exit

## What the config controls

`app:` is the Databricks Apps API shape: `git_repository` (defaults to the `origin`
remote), `resources` (names must match the `valueFrom` keys in `src/app.yaml`),
`user_api_scopes` (defaults to `src/manifest.yaml`), `compute_size`,
`compute_min_instances` / `compute_max_instances` and `telemetry_export_destinations`.
On an existing app only declared fields that differ are updated. `deploy:` holds
`source_code_path` (default `src`) and an optional default ref. `lakebase:` controls
the database preparation done as the deployer: `create_database` (default false)
creates the `postgres` resource's database if missing; `grant_app_access` (default
true) gives the app's service principal its Postgres role, CONNECT + CREATE and
usable pgvector; `shared` (default false) makes the app share schema `kasal_shared`
with the other apps on the database, acting as role `kasal_owner`.

## Troubleshooting

- `Attach the required app resources before deploying: serving-endpoint`: the
  config (or app) is missing a resource key `src/app.yaml` binds. The model must
  be a Model Serving endpoint with key `serving-endpoint`, not a Unity Gateway
  model service.
- `Branch '<x>' does not exist on <url>`: push the branch, or pass `--tag/--commit`.
- `Unset environment variables in the deploy config`: export the listed variables.
- `Lakebase database ... does not exist`: create it, or set `lakebase.create_database: true`.
- `<you> has no Postgres role on projects/...`: the deployer needs a Lakebase role on
  the branch (ask the project owner), or turn both `lakebase` settings off.
- `Could not install pgvector`: a superuser must run the printed `CREATE EXTENSION`.
- Slow remote build: deploy a pruned `marketplace-v*` tag with `--tag`.

# Lakebase setup for Kasal

Configure Kasal to use managed Lakebase PostgreSQL so crews, agents, tasks, and run history persist across Databricks Apps restarts.

By default, Kasal uses SQLite stored inside the Databricks Apps container. **SQLite is wiped on every restart or redeployment.** Lakebase provides managed PostgreSQL that lives outside the container, so crews, agents, tasks, and run history all persist across restarts.

## Before you begin

- Databricks CLI (`databricks`) installed and configured
- A Databricks workspace with Lakebase enabled
- A Databricks PAT token (`dapi...`)

## Step 1: Provision a Lakebase instance

```bash
databricks lakebase create \
  --name kasal-db \
  --capacity CU_1
```

Wait until the instance is `AVAILABLE`:

```bash
databricks lakebase get --name kasal-db
```

Note the `read_write_dns` hostname from the output; you'll need it in Step 3.

## Step 2: Create the kasal database

```bash
databricks psql kasal-db -- -c "CREATE DATABASE kasal;"
```

## Step 3: Store credentials in Databricks Secrets

```bash
# Create a secret scope (skip if it already exists)
databricks secrets create-scope kasal

# Store the Lakebase hostname (read_write_dns from Step 1)
databricks secrets put-secret kasal lakebase_server \
  --string-value "<read_write_dns>"

# Store your PAT token
databricks secrets put-secret kasal lakebase_pat \
  --string-value "dapi<your-pat>"
```

Verify:

```bash
databricks secrets list-secrets kasal
# Should show: lakebase_server, lakebase_pat
```

## Step 4: Configure src/app.yaml

Uncomment the Lakebase sections and fill in your values:

```yaml
command: ['python', 'entrypoint.py']

environment_vars:
  PYTHONPATH: './backend:${PYTHONPATH}'
  PYTHONUNBUFFERED: '1'
  FRONTEND_STATIC_DIR: './frontend_static'

  KASAL_LOG_LEVEL: 'INFO'
  KASAL_LOG_APP: 'INFO'
  KASAL_LOG_THIRD_PARTY: 'WARNING'
  KASAL_LOG_CONSOLE: 'true'
  KASAL_LOG_FILE: 'true'

  DATABASE_TYPE: 'postgres'
  POSTGRES_SERVER: <valueFrom lakebase-server>
  POSTGRES_USER: 'your-email@databricks.com'   # <-- your Databricks email
  POSTGRES_PASSWORD: <valueFrom lakebase-pat>
  POSTGRES_DB: 'kasal'
  POSTGRES_PORT: '5432'

resources:
  - name: lakebase-server
    type: secret
    scope: kasal                               # <-- your secret scope name
    key: lakebase_server
  - name: lakebase-pat
    type: secret
    scope: kasal
    key: lakebase_pat

apt_packages:
  - libpq-dev
```

## Step 5: Deploy

```bash
python src/build.py   # build frontend static assets
python src/deploy.py  # deploy to Databricks Apps
```

## Verify data is persisting

```bash
databricks psql kasal-db -- -d kasal -c "
SELECT
  (SELECT COUNT(*) FROM crews)            AS crews,
  (SELECT COUNT(*) FROM agents)           AS agents,
  (SELECT COUNT(*) FROM tasks)            AS tasks,
  (SELECT COUNT(*) FROM executionhistory) AS executions;
"
```

Data should survive app restarts and redeployments.

## Running a local backend on a shared schema

Apps on one database share the schema `kasal_shared` by acting as the NOLOGIN
owner role `kasal_owner` (see [Databricks App installation](./databricks-app-installation.md)).
A backend you run on your machine can use that same schema, provided it acts as
the same role:

1. Have an administrator of `kasal_owner` make your login a member, once:

   ```sql
   GRANT kasal_owner TO "<your-login>" WITH INHERIT TRUE, SET TRUE;
   ```

2. Export the role and the schema before starting the backend (`run.sh` or
   `uvicorn`), with the Lakebase connection variables you already use:

   ```bash
   export DATABASE_TYPE=postgres
   export KASAL_DB_ROLE=kasal_owner        # every connection runs SET ROLE to it
   export KASAL_DB_SCHEMA=kasal_shared     # the schema the apps use
   ```

Every connection then runs `SET ROLE kasal_owner`, so tables you create or alter
are owned by the shared role, as the apps' are. If your login is not a member,
the first connection fails with the `GRANT` above in its message.

A local run never reassigns anything: the `REASSIGN OWNED` that moves a login's
objects to the owner role runs only inside Databricks Apps. Objects your login
owns for itself (a pgvector extension installed by you, say) stay where they are.

A local backend also needs an identity the shared database knows. Requests that
carry no identity header run as `dev@localhost`, which is only persisted in a
local SQLite file; on a shared schema, send your own address (for example set
`VITE_DEV_USER_EMAIL` for the dev frontend) so you do not add a `dev@localhost`
user to the apps' user list.

## Related

- [Crew export and deployment](./crew-export-deployment.md): deploy a crew as a Databricks App
- [MLflow tracing in Kasal](./mlflow-tracing-setup.md): persist execution traces
- [Solution architecture guide](./ARCHITECTURE_GUIDE.md): where persistence fits the platform

Back to the [documentation hub](./README.md).

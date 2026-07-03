# DQX Data Quality Manager

[![Python 3.13](https://img.shields.io/badge/python-3.13-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Databricks](https://img.shields.io/badge/Databricks-Apps-FF3621.svg)](https://docs.databricks.com/dev-tools/databricks-apps/index.html)
[![DQX](https://img.shields.io/badge/DQX-Data%20Quality-green.svg)](https://databrickslabs.github.io/dqx/)
[![CI/CD Dev](https://github.com/dediggibyte/databricks_dqx_agent/actions/workflows/ci-cd-dev.yml/badge.svg)](https://github.com/dediggibyte/databricks_dqx_agent/actions/workflows/ci-cd-dev.yml)
[![Documentation](https://img.shields.io/badge/docs-GitHub%20Pages-blue)](https://dediggibyte.github.io/databricks_dqx_agent/)

**AI-powered data quality rule generation and validation for Databricks**

A Databricks App for generating, validating, and managing data quality rules using AI assistance with [Databricks DQX](https://databrickslabs.github.io/dqx/).

---

## Features

- **AI-Powered Generation** - Generate DQX rules from natural language prompts
- **Rule Validation** - Validate rules against actual data with pass/fail statistics
- **Version Control** - Store rules in Lakebase with full audit history
- **AI Analysis** - Get coverage insights and recommendations from AI
- **OBO Authentication** - Users only see data they have permission to access

---

## Quick Start

### Prerequisites

Before deploying, you need to set up the following:

1. **Databricks CLI** - Install and configure the CLI (**v1.6.0+** is required for the
   `databricks postgres` / Lakebase Autoscaling commands used by the bundle):
   - [Installation Guide](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/cli/install)
   - Authenticate: `databricks auth login -p <profile>` (or `--host https://your-workspace.cloud.databricks.com`)

2. **SQL Warehouse** - Get a running warehouse ID:
   ```bash
   databricks warehouses list --output json | jq -r '.[].id'
   ```

3. **Lakebase (Autoscaling Postgres)** - No manual setup. The bundle provisions it for you
   (`resources/lakebase.yml` → a `postgres_projects` resource that auto-creates the project,
   the `production` branch, a read/write endpoint, and the `databricks_postgres` database).
   You retrieve its host *after* the first deploy (see step 4 below).
   - Lakebase Autoscaling must be available in your workspace region
     (Azure Beta regions: `eastus2`, `westeurope`, `westus`).

### Option 1: CI/CD Deployment (Recommended)

The CI/CD pipeline automatically configures job IDs and environment variables. Set up GitHub Actions with the required secrets:

| Secret | Description |
|--------|-------------|
| `DATABRICKS_HOST` | Workspace URL |
| `DATABRICKS_CLIENT_ID` | Service Principal Client ID |
| `SQL_WAREHOUSE_ID` | SQL Warehouse ID |
| `LAKEBASE_HOST` | Lakebase PostgreSQL host |
| `LAKEBASE_DATABASE` | Lakebase database name |

Push to `main` branch to trigger automatic deployment to dev environment.

> **Note:** The CI/CD pipeline handles the two-pass deployment: first creates jobs, then regenerates `src/app.yaml` with job IDs and redeploys.

### Option 2: Local Deployment (Manual Configuration)

For local deployment, you must manually configure job IDs after the first deployment:

```bash
# 1. Clone and configure
git clone https://github.com/dediggibyte/databricks_dqx_agent.git
cd databricks_dqx_agent
export DATABRICKS_HOST="https://your-workspace.cloud.databricks.com"   # or use -p <profile>

# 2. First deployment (creates the jobs, the app, and the Lakebase project)
databricks bundle validate -t dev --var sql_warehouse_id=<your-warehouse-id>
databricks bundle deploy   -t dev --var sql_warehouse_id=<your-warehouse-id>
#    If this fails with "failed to read app ... does not exist or is deleted",
#    create the app once and re-run the deploy:
#      databricks apps create dqx-rule-generator-dev
#      databricks bundle deploy -t dev --var sql_warehouse_id=<your-warehouse-id>

# 3. Get the job IDs created by the bundle
databricks bundle summary -t dev --var sql_warehouse_id=<your-warehouse-id> -o json \
  | jq '.resources.jobs | to_entries[] | {(.key): .value.id}'

# 4. Get the Lakebase endpoint host (read/write DNS)
databricks postgres get-endpoint \
  projects/dqx-rules-dev/branches/production/endpoints/primary -o json \
  | jq -r '.status.hosts.host'

# 5. Update src/app.yaml with:
#    - SQL_WAREHOUSE_ID:      your SQL Warehouse ID (step 1 prereq)
#    - DQ_GENERATION_JOB_ID:  from step 3
#    - DQ_VALIDATION_JOB_ID:  from step 3
#    - LAKEBASE_HOST:         from step 4

# 6. Redeploy with the updated configuration, then start the app
databricks bundle deploy -t dev --var sql_warehouse_id=<your-warehouse-id>
databricks bundle run dqx_app -t dev --var sql_warehouse_id=<your-warehouse-id>   # prints the app URL
```

Access: `https://your-workspace.cloud.databricks.com/apps/dqx-rule-generator-dev`

> **Note:** Unlike CI/CD deployment, local deployment requires manual configuration of `src/app.yaml`
> with the job IDs and Lakebase host after the first deployment.
>
> **macOS keyring tip:** if a long `bundle deploy` fails with `cache update: exit status 45`
> (the CLI can't write the refreshed token to the keychain), re-login and run commands with
> file-based token storage: `DATABRICKS_AUTH_STORAGE=plaintext databricks auth login -p <profile>`,
> then prefix subsequent commands with `DATABRICKS_AUTH_STORAGE=plaintext`.

---

## Architecture

![DQX Architecture](docs/images/architecture.png)

### Authentication Model

| Component | Auth Method | Description |
|-----------|-------------|-------------|
| **Unity Catalog** | User Token (OBO) | Access data with user's permissions |
| **Jobs** | App Service Principal | Trigger generation/validation jobs |
| **Lakebase** | User OAuth | Store rules with user identity |

---

## Project Structure

```
databricks_dqx_agent/
├── src/                      # Flask app (deployed to Databricks Apps)
│   ├── app/                  # Application code
│   │   ├── routes/           # API endpoints
│   │   └── services/         # Business logic (databricks, ai, lakebase)
│   ├── templates/            # HTML templates
│   └── static/               # CSS and JavaScript
├── notebooks/                # Databricks notebooks (serverless jobs)
├── resources/                # DAB resource definitions
├── environments/             # Per-environment configs (dev, stage, prod)
├── docs/                     # Documentation (MkDocs)
└── .github/                  # CI/CD workflows
```

---

## Configuration

### Required Environment Variables

Set in `src/app.yaml`:

| Variable | Description | How to set |
|----------|-------------|------------|
| `SQL_WAREHOUSE_ID` | SQL Warehouse ID for queries | Manual |
| `DQ_GENERATION_JOB_ID` | Job ID for rule generation | Auto (CI/CD) or Manual (local) |
| `DQ_VALIDATION_JOB_ID` | Job ID for rule validation | Auto (CI/CD) or Manual (local) |
| `LAKEBASE_HOST` | Lakebase PostgreSQL host | Manual |
| `LAKEBASE_DATABASE` | Lakebase database name | Manual |

### Optional

| Variable | Description | Default |
|----------|-------------|---------|
| `MODEL_SERVING_ENDPOINT` | AI model endpoint | `databricks-claude-sonnet-4-5` |

---

## Local Development

```bash
export DATABRICKS_HOST="https://your-workspace.cloud.databricks.com"
export DATABRICKS_TOKEN="your-token"
export DQ_GENERATION_JOB_ID="your-job-id"
export DQ_VALIDATION_JOB_ID="your-job-id"
export SQL_WAREHOUSE_ID="your-warehouse-id"

cd src
pip install -r requirements.txt
python wsgi.py
```

---

## Documentation

| Document | Description |
|----------|-------------|
| [Quick Start](docs/runbook.md) | Deployment guide |
| [Configuration](docs/configuration.md) | Environment variables |
| [Authentication](docs/authentication.md) | OBO and security |
| [Architecture](docs/architecture.md) | System design |
| [API Reference](docs/api-reference.md) | REST endpoints |
| [DQX Checks](docs/dqx-checks.md) | Available check functions |
| [CI/CD](docs/ci-cd.md) | GitHub Actions setup |

**Full Documentation:** [https://dediggibyte.github.io/databricks_dqx_agent/](https://dediggibyte.github.io/databricks_dqx_agent/)

---

## CI/CD

| Environment | Trigger | Workflow |
|-------------|---------|----------|
| `dev` | Push to main, PR | `ci-cd-dev.yml` |
| `stage` | Manual | `ci-cd-stage.yml` |
| `prod` | Manual | `ci-cd-prod.yml` |

---

## Resources

- [Databricks DQX Documentation](https://databrickslabs.github.io/dqx/)
- [Databricks Apps Guide](https://docs.databricks.com/dev-tools/databricks-apps/index.html)
- [Databricks Asset Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)

---

## Acknowledgements

This repository is based on the original project created by [Nivethan Venkatachalam](https://github.com/dediggibyte/databricks_dqx_agent).

---

## License

MIT License - see [LICENSE](LICENSE) for details.

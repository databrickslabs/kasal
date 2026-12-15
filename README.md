<div align="center">
  <img src="./src/frontend/public/kasal-mark.png" alt="Kasal logo" width="128" height="128" />
  <h1>Kasal</h1>
  <p><strong>Build intelligent AI agent workflows with visual simplicity and enterprise power.</strong></p>
  <p>
    <a href="https://www.youtube.com/watch?v=0d5e5rSe5JI">
      <img src="https://img.youtube.com/vi/0d5e5rSe5JI/hqdefault.jpg" alt="Watch the Kasal demo on YouTube" width="480" />
    </a>
  </p>
</div>

Kasal turns complex AI orchestration into an intuitive visual experience. Design, deploy, and monitor autonomous AI agents that collaborate to solve real-world business problems — without writing orchestration code.

## Why Kasal?

- **Visual Workflow Designer** — Drag-and-drop canvas for composing sophisticated agent interactions
- **Enterprise-Ready** — Built for Databricks with OAuth, teamspace isolation, and scale in mind
- **Extensible Toolkit** — A rich library of tools, including Genie, MCP servers, custom APIs, and data connectors
- **Real-Time Monitoring** — Live execution tracking with detailed logs, traces, and performance insights
- **Production-Grade** — Robust error handling, retry logic, and enterprise deployment patterns

## What You Can Build

- **Data Analysis Pipelines** — Agents that query, analyze, and visualize your data
- **Content Generation Systems** — Collaborative agents for research, writing, and content creation
- **Business Process Automation** — Intelligent workflows that adapt and make decisions
- **Customer Support Assistants** — Multi-agent systems with specialized knowledge domains
- **Research & Development** — Agents that gather, synthesize, and present insights

## Get Started in Minutes

### Databricks Marketplace (Recommended)
Install directly from the Databricks Apps Marketplace with one click — the best path for production, with automatic updates and enterprise support.

### Deploy from Source
Use the deployment script in this repository for custom installations. Ideal for tailored configurations and advanced setups.

### Local Development
A quick setup for testing and development — requires Python 3.11 (pinned `>=3.11,<3.12`), [uv](https://docs.astral.sh/uv/) and Node.js 22.

```bash
cd src/backend && ./run.sh          # API on http://127.0.0.1:8000, SQLite by default
cd src/frontend && npm ci && npm start   # UI on http://localhost:3000
```

`run.sh` syncs dependencies with `uv`, binds to loopback, and enables a local development identity (`LOCAL_DEV_AUTH`). See the [Quick Start](src/docs/QUICK_START.md#run-locally) for details.

### Install with pip
One package for both ways of working — requires Python 3.11.

```bash
pip install kasal
```

| You want | Run | You get |
|----------|-----|---------|
| The visual designer on your machine | `LOCAL_DEV_AUTH=true kasal` | UI and API on `http://127.0.0.1:8000` |
| Runs without the UI (terminal, scripts, CI) | `kasal init` → `kasal validate` → `kasal run <run>` | Output files in `out/<run>/`; exit code 0 only when every run succeeded |
| The same against a deployed Kasal | Set `server.url` in `kasal.yml`, then `kasal run <run> --allow-host <host>` | The run in that server's history; nothing there is replaced without `--replace` |

```text
 kasal.yml + crews/*.json + flows/*.json ──▶ kasal run ──▶ out/<run>/result.json, metric_views/, sql/, …
                 (no credentials inside)      │
                 Databricks secret scope ─────┘   in-process (no port, no UI) or a deployed Kasal
```

See [Installing Kasal with pip](src/docs/PIP_PACKAGE.md), [Run Kasal without the UI](src/docs/headless-runs.md), and the [Power BI to metric views walkthrough](src/docs/powerbi/03-migration-without-the-ui.md).

## See It in Action

![Kasal UI Screenshot](./src/frontend/public/kasal-ui-screenshot.png)
*The visual workflow designer for building AI agent collaborations*

Create your first agent workflow in under two minutes:

1. **Design** — Drag agents onto the canvas and define their roles
2. **Connect** — Link agents together to form collaboration flows
3. **Execute** — Hit run and watch your agents work as a team
4. **Monitor** — Follow real-time logs and execution traces

---

## Documentation

| Topic | Description |
|-------|-------------|
| **[Why Kasal](src/docs/WHY_KASAL.md)** | What problems it solves and who it's for |
| **[Solution Architecture](src/docs/ARCHITECTURE_GUIDE.md)** | Layers, lifecycles, and platform integration |
| **[Code Structure](src/docs/CODE_STRUCTURE_GUIDE.md)** | Where things live and how to navigate the repo |
| **[Developer Guide](src/docs/DEVELOPER_GUIDE.md)** | Local setup, config, and extension patterns |
| **[API Reference](src/docs/api_endpoints.md)** | REST endpoints, payloads, and errors |
| **[Configuration](src/docs/CONFIGURATION.md)** | Environment variables, defaults, and where they are read |
| **[Pip Package](src/docs/PIP_PACKAGE.md)** | Install with pip, the `kasal` command, upgrades |
| **[Run Without the UI](src/docs/headless-runs.md)** | Run exported crews and flows from a terminal or CI |

### More Documentation
- **[Docs Hub](src/docs/README.md)** - Documentation index
- **[End‑User Tutorial Catalog](src/docs/END_USER_TUTORIAL_CATALOG.md)** - Screenshot-ready walkthroughs
- **[Testing Guide](src/backend/tests/README.md)** - Testing strategy and coverage
- **[Continuous Integration](src/docs/continuous-integration.md)** - CI workflows and how to run the checks locally
- **[Contributing](CONTRIBUTING.md)** - How to set up, test, and submit a change

---

## Architecture

Kasal follows a clean, layered architecture designed for scalability and maintainability:

**Frontend (React)** → **API (FastAPI)** → **Services** → **Repositories** → **Database**

Agents run on Kasal's own runtime (`src/backend/src/services/execution/runtime/`), with CrewAI available as an alternative harness. See [Harnesses](src/docs/harnesses.md).

## License

Licensed under the [Databricks License](src/LICENSE)

---

## Additional Resources

[Unlocking Databricks Marketplace: A Hands-On Guide for Data Consumers](https://www.databricks.com/dataaisummit/session/unlocking-databricks-marketplace-hands-guide-data-consumers)
# Tool 82 - Power BI DAX executor

**What it is:** Executes a pre-written DAX `EVALUATE` statement directly against a Power BI semantic model and returns the results. No LLM.

---

## Why it exists

Tools 72 and 80 generate DAX from natural language. But sometimes you already *have* the DAX: you wrote it, copied it from Power BI Desktop, or validated it previously. In that case, you don't need LLM generation. Tool 82 is the lightweight execution-only tool.

## What problem it solves

- **Known DAX execution:** Run a tested, known-good query programmatically without LLM overhead
- **Integration workflows:** After Tool 80 produces a DAX query, save it and re-run via Tool 82 on future calls (faster, no LLM cost)
- **Debugging:** Test whether a specific DAX query works against a model before building a crew around it

---

## How it works

```text
Receive DAX EVALUATE statement as plain text
  |
  v
Authenticate to Power BI Execute Queries API
  |
  v
Execute query
  |
  v
Return results in chosen format
```

Simple. No generation and no hallucination detection. Throttling (HTTP 429) and transient failures (HTTP 502/503/504, timeouts, dropped connections) are retried with the shared Power BI retry policy: up to 5 attempts when throttled, honouring `Retry-After` (at most 240 seconds of waiting in total), and up to 3 attempts on a transient failure. An error in the query itself is not retried.

---

## Microsoft API reference

Uses: `POST /groups/{groupId}/datasets/{datasetId}/executeQueries`
Docs: [Datasets - ExecuteQueries](https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/execute-queries)

---

## Authentication

**Non-Admin SP** (workspace member) with `SemanticModel.ReadWrite.All`, or user OAuth token.
See [Authentication Setup](./01-authentication-setup.md).

---

## Configuration

| Parameter | Required | Description |
|-----------|----------|-------------|
| `workspace_id` | Yes | Power BI Workspace GUID |
| `dataset_id` | Yes | Semantic Model / Dataset GUID |
| `dax_query` | Yes | Full `EVALUATE` DAX statement |
| `auth_method` | No | `service_principal`, `service_account`, or `user_oauth`; detected from the credentials when empty |
| `tenant_id` | SP/SA | Azure AD tenant ID |
| `client_id` | SP | SP application client ID |
| `client_secret` | SP | SP client secret |
| `username` | SA | User principal name |
| `password` | SA | Password |
| `access_token` | OAuth | Pre-obtained Bearer token |
| `output_format` | No | `markdown` (default), `json`, or `table` |
| `max_rows` | No | Rows returned at most (default: `1000`); the answer says when it was truncated |

---

## Example crew

```json
{
  "name": "Run Known DAX Query",
  "tasks": [{
    "name": "Execute revenue by region query",
    "description": "Execute the validated DAX query for revenue by region",
    "tool_ids": [82],
    "tool_config": {
      "82": {
        "workspace_id": "{workspace_id}",
        "dataset_id": "{dataset_id}",
        "tenant_id": "{tenant_id}",
        "client_id": "{client_id}",
        "client_secret": "{client_secret}",
        "auth_method": "service_principal",
        "dax_query": "EVALUATE SUMMARIZECOLUMNS('Geography'[Region], \"Total Revenue\", [Total Revenue]) ORDER BY [Total Revenue] DESC",
        "output_format": "markdown"
      }
    }
  }]
}
```

---

## Example DAX queries

```dax
-- Simple measure
EVALUATE ROW("Total Revenue", [Total Revenue])

-- Grouped summary
EVALUATE
SUMMARIZECOLUMNS(
    'Date'[Year],
    'Geography'[Country],
    "Revenue", [Total Revenue],
    "Units", [Total Units]
)
ORDER BY 'Date'[Year] DESC, [Revenue] DESC

-- Filtered
EVALUATE
CALCULATETABLE(
    SUMMARIZECOLUMNS('Product'[Category], "Sales", [Total Sales]),
    'Date'[Year] = 2025
)
```

---

## When to use versus other tools

| Scenario | Use |
|----------|-----|
| You have a working DAX query | **Tool 82** (this tool) |
| Natural language to DAX to answer (one shot) | Tool 72 |
| Multi-step: fetch model, reduce, generate | Tools 79, 81, 80 |

---

## Notes

- The DAX query must be a complete `EVALUATE` statement; partial expressions like `[Total Revenue]` will fail
- A query error is not retried: fix the query and re-run. Throttling and transient failures are retried (see How it works)
- The agent can pass `dax_query`, `output_format` and `max_rows` in a call. A value the agent passes wins over the configured one, and the configured one wins over the default. The workspace, dataset and credentials come only from the configuration. See [Arguments and configuration](../TOOLS.md#arguments-and-configuration-which-value-a-call-uses)
- In the table formats a column header is the column's own name (`Sales[Amount]` and `[Sales].[Amount]` both show `Amount`; a `ROW` alias `[tgt]` shows `tgt`), and an empty (null) value is an empty cell
- Results are bounded by Power BI's default row limit for Execute Queries API

## See also

- [Power BI integration hub](./README.md)
- [Authentication and service principal setup](./01-authentication-setup.md)

Back to the [Power BI integration hub](./README.md).

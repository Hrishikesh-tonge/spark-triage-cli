# spark-triage-cli

A dual-audience Apache Spark, PySpark, SQL, and Delta Lake stack trace triage tool powered by **Databricks AI Search (Hybrid RAG)** and **Databricks Foundation Model APIs**.

Run it **automatically inside Databricks Lakeflow Jobs** whenever a scheduled pipeline fails, or run it **on-demand from your terminal** against failed Databricks Job Run IDs and noisy **YARN / EMR / Cloudera / Kubernetes** logs. It strips boilerplate, scrubs secrets locally, retrieves matching error runbooks, and produces:

1. **Engineering Triage:** 3-bullet root cause + platform-specific config/code fix.
2. **Business Team Update:** Jargon-free explanation + copy-paste Slack/email draft.

![CLI Demo](assets/demo.gif)

---

## Architecture

```mermaid
flowchart LR
    subgraph Inputs
        A[Automated Lakeflow Task<br/>Run if: At least one failed]
        B[On-Demand CLI<br/>Run ID · File · Dir · stdin]
    end

    A --> C[Local Pre-Cleaner<br/>& PII Scrubber]
    B --> C

    C -->|Trimmed & Scrubbed<br/>60–80% fewer tokens| D[Databricks AI Search<br/>Delta Sync Hybrid Index]
    D -->|Platform-Ranked Runbooks| E[Databricks LLM Endpoint<br/>Single-Pass Pydantic JSON]
    C --> E

    subgraph Outputs
        E --> F[Unity Catalog Delta Table<br/>triage_reports + SQL Alerts]
        E --> G[Engineering Panel<br/>3-Bullet Root Cause + Fix]
        E --> H[Business Panel<br/>Impact + Slack/Email Draft]
    end
```

---

## Key Features
- **Zero-Touch Databricks Automation:** Attach `notebooks/02_auto_triage_task.ipynb` to any scheduled job—healthy runs skip it at zero compute/token cost, while failed runs automatically capture `{{job.run_id}}`, diagnose the root failure, and persist the report to Delta.
- **Platform-Agnostic CLI:** Works with the Databricks Jobs API as well as YARN, AWS EMR, Cloudera (CDP/CDH), Azure Synapse, and Kubernetes (`kubectl logs`).
- **Local Privacy & Token Guardrails:** Strips `INFO` heartbeats and repetitive JVM frames before calling any API; masks IPs, JDBC hosts, cloud bucket paths, Kerberos principals, emails, and tokens locally.
- **Multi-Platform Runbook KB:** Ships with 80+ curated Spark, Delta Lake, YARN, EMR, and K8s failure runbooks (`kb/spark_errors.json`).
- **Zero-Databricks Fallback:** Use `--local` to run against the local JSON knowledge base (plus any OpenAI-compatible `LLM_BASE_URL` / `LLM_API_KEY`).

---

## Quickstart (Under 5 Minutes)

### 1. Clone & Install
```bash
git clone [https://github.com/](https://github.com/)<your-username>/spark-triage-cli.git
cd spark-triage-cli
python -m venv .venv
# Windows: .venv\Scripts\activate | macOS/Linux: source .venv/bin/activate
pip install -e .
```

### 2. Provision the Databricks Backend (Works on Free Edition)
1. Connect this repository to your Databricks workspace as a **Git folder** (or upload `notebooks/` and `kb/spark_errors.json`).
2. Run `notebooks/01_setup_kb.ipynb` on **Serverless** compute. It creates:
   - A Unity Catalog Delta table (`workspace.default.spark_errors_kb`) with Change Data Feed enabled.
   - An AI Search Standard Endpoint (`spark-triage-endpoint`) and a `TRIGGERED` Delta Sync Index (`workspace.default.spark_errors_index`).

### 3. Configure `.env` for Local CLI Usage
Copy `.env.example` to `.env` and fill in your workspace host, active LLM model name, and a **least-privilege Personal Access Token** with these scopes:

| Scope | Permission | Required For |
|---|---|---|
| `vector-search` | Read + Write | Querying the AI Search / Vector Search index |
| `ai-search` | Read + Write | AI Search endpoint access |
| `model-serving` | Read + Write | Calling `/serving-endpoints` LLM models |
| `ai-gateway` | Read + Write | AI Gateway routed models (if enabled) |
| `jobs` | Read | Fetching failed Databricks Job Run traces (`run` command) |

---

## Mode 1: Automated Databricks Job Triage

Attach `notebooks/02_auto_triage_task.ipynb` to any existing scheduled Lakeflow Job to triage failures automatically without manual Run IDs:

![Automated Job DAG](assets/job_dag.png)

1. Open your scheduled job under **Jobs & Pipelines → Tasks → Add task**.
2. Configure the task:
   - **Task name:** `auto_triage`
   - **Type:** `Notebook` → `notebooks/02_auto_triage_task.ipynb` (from your Git folder)
   - **Compute:** `Serverless`
   - **Depends on:** Select all upstream ETL tasks to monitor
   - **Run if dependencies:** **`At least one failed`**
3. Add **Task Parameters** using Databricks dynamic value references:
   - `job_run_id` = `{{job.run_id}}`
   - `job_name` = `{{job.name}}`
   - `fail_after_triage` = `false` *(set to `true` to re-fail the task after logging so the parent job remains in a `Failed` state)*

### Querying & Alerting on Automated Reports
Every triggered failure appends a structured record to `workspace.default.triage_reports`:

```sql
SELECT
  triage_timestamp_utc,
  job_name,
  job_run_id,
  error_category,
  root_cause_bullets,
  suggested_fix,
  stakeholder_message_draft
FROM workspace.default.triage_reports
ORDER BY triage_timestamp_utc DESC
LIMIT 10;
```

> **Free Edition Alerting Tip:** Point a **Databricks SQL Alert** at the query above (filtering `WHERE triage_timestamp_utc >= current_timestamp() - INTERVAL 15 MINUTES` and triggering when row count `> 0`) to email both `suggested_fix` and `stakeholder_message_draft` automatically. On paid workspaces, uncomment the Slack webhook block in Cell 6 of `02_auto_triage_task.ipynb`.

---

## Mode 2: On-Demand CLI Usage

```bash
# Triage a legacy YARN / EMR / Cloudera log file
spark-triage file examples/yarn_oom_137.log

# Inspect the scrubbed & compressed trace sent to the LLM
spark-triage file examples/yarn_oom_137.log --show-trace

# Pipe live logs from stdin and format a business-only Slack update
cat examples/emr_schema_drift.log | spark-triage stdin --audience business --format slack

# Scan a multi-container log directory for fatal stderr blocks
spark-triage dir ./spark-logs/

# Fetch and triage a failed Databricks Job directly by Run ID
spark-triage run 123456789

# Run without Databricks AI Search using the local JSON runbook fallback
spark-triage file examples/databricks_delta_conflict.log --local
```

### CLI Options
- `--audience, -a`: `both` (default) | `tech` | `business`
- `--format, -f`: `terminal` (default) | `markdown` | `slack` | `json`
- `--local`: Retrieve runbooks from local `kb/spark_errors.json` instead of Databricks AI Search
- `--show-trace`: Print the trimmed and redacted stack trace sent to the LLM

---

## Repository Structure

```text
spark-triage-cli/
├── assets/                   # Terminal GIF and Job DAG screenshots
├── examples/                 # Anonymized YARN, EMR, and Databricks sample logs
├── kb/
│   └── spark_errors.json     # 80+ curated multi-platform Spark/Delta error runbooks
├── notebooks/
│   ├── 01_setup_kb.ipynb     # Provisions Delta table + AI Search Delta Sync Index
│   └── 02_auto_triage_task.ipynb # Automated Lakeflow Job failure-handler task
└── src/spark_triage/
    ├── config.py             # Environment & credential loader
    ├── ingestion.py          # Databricks Jobs API + file/dir/stdin adapters
    ├── normalizer.py         # Platform fingerprinter, trace trimmer & PII scrubber
    ├── rag.py                # Databricks AI Search hybrid retriever + local fallback
    ├── synthesizer.py        # Single-pass Pydantic dual-audience LLM synthesis
    └── cli.py                # Typer CLI & Rich output renderers
```

## Extending the Knowledge Base
Add your team's internal pipeline errors to `kb/spark_errors.json` and re-run `notebooks/01_setup_kb.ipynb` to sync the Delta table and AI Search index.
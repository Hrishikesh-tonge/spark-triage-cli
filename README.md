# spark-triage-cli

A dual-audience Apache Spark, PySpark, SQL, and Delta Lake stack trace triage CLI powered by **Databricks AI Search (Hybrid RAG)** and **Databricks Foundation Model APIs**.

Feed it a failed **Databricks Job Run ID** or noisy **YARN / EMR / Cloudera / Kubernetes** logs—it trims boilerplate, scrubs secrets locally, retrieves matching error runbooks, and outputs:
1. **Engineering Triage:** 3-bullet root cause + platform-specific config/code fix.
2. **Business Team Update:** Jargon-free explanation + copy-paste Slack/email draft.

![Demo](assets/demo.gif)

## Architecture

```mermaid
flowchart LR
    A[Databricks Job Run ID<br/>Jobs API] --> C[Local Pre-Cleaner<br/>& PII Scrubber]
    B[Legacy / External Logs<br/>File · Dir · stdin] --> C
    C -->|Trimmed & Scrubbed<br/>60-80% fewer tokens| D[Databricks AI Search<br/>Delta Sync Hybrid Index]
    D -->|Platform-Ranked Runbooks| E[Databricks LLM Endpoint<br/>Single-Pass Pydantic JSON]
    C --> E
    E --> F[Engineering Panel<br/>3-Bullet Root Cause + Fix]
    E --> G[Business Panel<br/>Impact + Slack/Email Draft]
```

## Key Features
- **Platform-Agnostic:** Works with Databricks Jobs API as well as YARN, AWS EMR, Cloudera (CDP/CDH), Azure Synapse, and Kubernetes (`kubectl logs`).
- **Local Privacy & Token Guardrails:** Strips `INFO` heartbeats and repetitive JVM frames before calling any API; masks IPs, JDBC hosts, cloud bucket paths, Kerberos principals, emails, and tokens locally.
- **Multi-Platform Runbook KB:** Ships with 80+ curated Spark, Delta Lake, YARN, EMR, and K8s failure runbooks (`kb/spark_errors.json`).
- **Zero-Databricks Fallback:** Use `--local` to run against the local JSON knowledge base (plus any OpenAI-compatible `LLM_BASE_URL` / `LLM_API_KEY`).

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
1. Upload `notebooks/01_setup_kb.ipynb` and `kb/spark_errors.json` to your Databricks workspace (or connect this repo as a Git folder).
2. Run `01_setup_kb.ipynb` on **Serverless** compute. It creates:
   - A Unity Catalog Delta table (`workspace.default.spark_errors_kb`) with Change Data Feed enabled.
   - An AI Search Standard Endpoint and a `TRIGGERED` Delta Sync Index.

### 3. Configure `.env` with a Scoped PAT
Copy `.env.example` to `.env` and fill in your workspace host, active LLM model name, and a **least-privilege Personal Access Token** with these scopes:

| Scope | Permission | Required For |
|---|---|---|
| `vector-search` | Read + Write | Querying the AI Search / Vector Search index |
| `ai-search` | Read + Write | AI Search endpoint access |
| `model-serving` | Read + Write | Calling `/serving-endpoints` LLM models |
| `ai-gateway` | Read + Write | AI Gateway routed models (if enabled) |
| `jobs` | Read | Fetching failed Databricks Job Run traces (`run` command) |

## Usage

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

## Extending the Knowledge Base
Add your team's internal pipeline errors to `kb/spark_errors.json` and re-run `notebooks/01_setup_kb.ipynb` to sync the Delta table and AI Search index.
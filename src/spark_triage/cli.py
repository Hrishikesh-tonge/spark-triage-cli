from __future__ import annotations

import contextlib
import io
import warnings
from enum import Enum
from pathlib import Path
from typing import Optional

# Suppress noisy third-party SDK warnings before importing downstream packages
warnings.filterwarnings("ignore", category=UserWarning, module=r"pydantic.*")
warnings.filterwarnings("ignore", message=r".*urllib3.*chardet.*")

import typer
from rich import box
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from spark_triage.config import load_settings
from spark_triage.ingestion import (
    RawLogPayload,
    ingest_databricks_run,
    ingest_directory,
    ingest_file,
    ingest_stdin,
)
from spark_triage.normalizer import NormalizedLog, normalize_log
from spark_triage.rag import RetrievedRunbook, retrieve_from_databricks, retrieve_from_local_kb
from spark_triage.synthesizer import TriageReport, synthesize_triage

app = typer.Typer(
    name="spark-triage",
    help="Dual-audience PySpark / SQL / Delta stack trace triage CLI powered by Databricks AI Search & AI Gateway.",
    no_args_is_help=True,
    add_completion=False,
)

console = Console()
err_console = Console(stderr=True)


class Audience(str, Enum):
    both = "both"
    tech = "tech"
    business = "business"


class OutputFormat(str, Enum):
    terminal = "terminal"
    markdown = "markdown"
    slack = "slack"
    json = "json"


def _render_terminal(
    report: TriageReport,
    normalized: NormalizedLog,
    audience: Audience,
    show_trace: bool,
) -> None:
    meta = Table.grid(padding=(0, 2))
    meta.add_column(style="bold dim")
    meta.add_column()
    meta.add_row("Platform", f"[bold cyan]{report.detected_platform.upper()}[/bold cyan]")
    meta.add_row("Category", report.error_category)
    meta.add_row("Confidence", report.confidence.upper())
    if report.matched_runbook_ids:
        meta.add_row("Matched Runbooks", ", ".join(report.matched_runbook_ids))

    stats = (
        f"{normalized.original_chars:,} -> {normalized.cleaned_chars:,} chars "
        f"({normalized.reduction_pct:.0f}% noise trimmed)"
    )
    meta.add_row("Log Compression", stats)

    if normalized.redaction_counts:
        redacted = ", ".join(f"{k}: {v}" for k, v in normalized.redaction_counts.items())
        meta.add_row("PII / Secrets Scrubbed", f"[green]{redacted}[/green]")

    console.print(Panel(meta, title="[bold]Triage Summary[/bold]", box=box.ROUNDED, border_style="dim"))

    if show_trace:
        console.print(
            Panel(
                Text(normalized.cleaned_trace),
                title="[bold dim]Cleaned & Scrubbed Trace Sent to LLM[/bold dim]",
                box=box.ROUNDED,
                border_style="dim",
            )
        )

    if audience in (Audience.both, Audience.tech):
        bullets = "\n".join(f"• {b}" for b in report.root_cause_bullets)
        tech_body = f"[bold]Root Cause[/bold]\n{bullets}\n\n[bold]Suggested Fix[/bold]\n{report.suggested_fix}"
        console.print(
            Panel(
                tech_body,
                title="[bold cyan]Engineering Triage[/bold cyan]",
                box=box.ROUNDED,
                border_style="cyan",
            )
        )

    if audience in (Audience.both, Audience.business):
        biz_body = (
            f"[bold]What Happened[/bold]\n{report.business_summary}\n\n"
            f"[bold]Action Plan[/bold]\n{report.business_action_plan}\n\n"
            f"[bold]Copy-Paste Stakeholder Update[/bold]\n[italic]{report.stakeholder_message_draft}[/italic]"
        )
        console.print(
            Panel(
                biz_body,
                title="[bold green]Business Team Update[/bold green]",
                box=box.ROUNDED,
                border_style="green",
            )
        )


def _render_markdown(report: TriageReport, audience: Audience) -> None:
    lines = [
        f"## Spark Triage Report — `{report.detected_platform.upper()}` | {report.error_category}",
        f"**Confidence:** {report.confidence} | **Runbooks:** {', '.join(report.matched_runbook_ids) or 'None'}",
        "",
    ]
    if audience in (Audience.both, Audience.tech):
        lines.append("### Engineering Diagnosis")
        lines.extend(f"- {b}" for b in report.root_cause_bullets)
        lines.extend(["", "**Suggested Fix:**", report.suggested_fix, ""])
    if audience in (Audience.both, Audience.business):
        lines.extend(
            [
                "### Business Stakeholder Update",
                f"**What Happened:** {report.business_summary}",
                "",
                f"**Action Plan:** {report.business_action_plan}",
                "",
                "**Ready-to-Send Update:**",
                f"> {report.stakeholder_message_draft}",
            ]
        )
    print("\n".join(lines))


def _render_slack(report: TriageReport, audience: Audience) -> None:
    parts: list[str] = []
    if audience in (Audience.both, Audience.business):
        parts.append(f"*Pipeline Update ({report.error_category})*\n{report.stakeholder_message_draft}")
    if audience in (Audience.both, Audience.tech):
        bullets = "\n".join(f"• {b}" for b in report.root_cause_bullets)
        parts.append(
            f"*Engineering Notes ({report.detected_platform.upper()})*\n"
            f"{bullets}\n"
            f"*Fix:* {report.suggested_fix}"
        )
    print("\n\n".join(parts))


def _execute_pipeline(
    payload: RawLogPayload,
    audience: Audience,
    fmt: OutputFormat,
    local_kb: bool,
    kb_path: Path,
    show_trace: bool,
) -> None:
    settings = load_settings(require_databricks=True)

    with err_console.status("[dim]Normalizing log & scrubbing secrets...[/dim]"):
        normalized = normalize_log(payload)

    with err_console.status(
        "[dim]Retrieving matching Spark runbooks...[/dim]"
    ):
        runbooks: list[RetrievedRunbook]
        if local_kb:
            runbooks = retrieve_from_local_kb(normalized, kb_path=kb_path)
        else:
            # Capture SDK's hardcoded [NOTICE] print so terminal/JSON/Slack output stays clean
            with contextlib.redirect_stdout(io.StringIO()):
                runbooks = retrieve_from_databricks(normalized, settings)

    with err_console.status("[dim]Synthesizing engineering & business triage...[/dim]"):
        report = synthesize_triage(normalized, runbooks, settings)

    if fmt == OutputFormat.json:
        print(report.model_dump_json(indent=2))
    elif fmt == OutputFormat.markdown:
        _render_markdown(report, audience)
    elif fmt == OutputFormat.slack:
        _render_slack(report, audience)
    else:
        _render_terminal(report, normalized, audience, show_trace)


def _run_safely(fn) -> None:
    try:
        fn()
    except Exception as exc:
        err_console.print(f"[bold red]Error:[/bold red] {exc}")
        raise typer.Exit(code=1)


@app.command()
def file(
    path: Path = typer.Argument(..., help="Path to a Spark/YARN/EMR/Databricks log file."),
    audience: Audience = typer.Option(Audience.both, "--audience", "-a", help="Target audience view."),
    fmt: OutputFormat = typer.Option(OutputFormat.terminal, "--format", "-f", help="Output format."),
    local: bool = typer.Option(False, "--local", help="Use local kb/spark_errors.json instead of Databricks AI Search."),
    kb_path: Path = typer.Option(Path("kb/spark_errors.json"), "--kb-path", help="Local KB path when using --local."),
    show_trace: bool = typer.Option(False, "--show-trace", help="Display the cleaned/scrubbed trace sent to the LLM."),
) -> None:
    """Triage a Spark stack trace from a local log file (YARN, EMR, Cloudera, Databricks, K8s)."""
    _run_safely(lambda: _execute_pipeline(ingest_file(path), audience, fmt, local, kb_path, show_trace))


@app.command(name="dir")
def directory(
    path: Path = typer.Argument(..., help="Directory containing multi-container Spark logs."),
    audience: Audience = typer.Option(Audience.both, "--audience", "-a", help="Target audience view."),
    fmt: OutputFormat = typer.Option(OutputFormat.terminal, "--format", "-f", help="Output format."),
    local: bool = typer.Option(False, "--local", help="Use local kb/spark_errors.json instead of Databricks AI Search."),
    kb_path: Path = typer.Option(Path("kb/spark_errors.json"), "--kb-path", help="Local KB path when using --local."),
    show_trace: bool = typer.Option(False, "--show-trace", help="Display the cleaned/scrubbed trace sent to the LLM."),
) -> None:
    """Scan a log directory for fatal Spark/Java/Python stderr blocks and triage them."""
    _run_safely(lambda: _execute_pipeline(ingest_directory(path), audience, fmt, local, kb_path, show_trace))


@app.command()
def stdin(
    audience: Audience = typer.Option(Audience.both, "--audience", "-a", help="Target audience view."),
    fmt: OutputFormat = typer.Option(OutputFormat.terminal, "--format", "-f", help="Output format."),
    local: bool = typer.Option(False, "--local", help="Use local kb/spark_errors.json instead of Databricks AI Search."),
    kb_path: Path = typer.Option(Path("kb/spark_errors.json"), "--kb-path", help="Local KB path when using --local."),
    show_trace: bool = typer.Option(False, "--show-trace", help="Display the cleaned/scrubbed trace sent to the LLM."),
) -> None:
    """Triage piped logs from stdin (e.g., yarn logs, kubectl logs, or CI/CD output)."""
    _run_safely(lambda: _execute_pipeline(ingest_stdin(), audience, fmt, local, kb_path, show_trace))


@app.command()
def run(
    run_id: int = typer.Argument(..., help="Failed Databricks Job Run ID (Leg 1)."),
    audience: Audience = typer.Option(Audience.both, "--audience", "-a", help="Target audience view."),
    fmt: OutputFormat = typer.Option(OutputFormat.terminal, "--format", "-f", help="Output format."),
    local: bool = typer.Option(False, "--local", help="Use local kb/spark_errors.json instead of Databricks AI Search."),
    kb_path: Path = typer.Option(Path("kb/spark_errors.json"), "--kb-path", help="Local KB path when using --local."),
    show_trace: bool = typer.Option(False, "--show-trace", help="Display the cleaned/scrubbed trace sent to the LLM."),
) -> None:
    """Fetch a failed Databricks Job Run trace via Jobs API and triage it."""
    def _task() -> None:
        settings = load_settings(require_databricks=True)
        with err_console.status(f"[dim]Fetching Databricks run {run_id}...[/dim]"):
            payload = ingest_databricks_run(run_id, settings)
        _execute_pipeline(payload, audience, fmt, local, kb_path, show_trace)

    _run_safely(_task)


if __name__ == "__main__":
    app()
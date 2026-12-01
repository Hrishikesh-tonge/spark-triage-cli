from __future__ import annotations

import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

from databricks.sdk import WorkspaceClient

from spark_triage.config import Settings

# Cap raw file reads so a 500 MB legacy YARN dump never blows up local RAM.
# Reading the tail captures the final failure & stack trace.
MAX_BYTES_PER_FILE = 2 * 1024 * 1024  # 2 MB tail
ERROR_MARKERS = (
    "Exception",
    "Error:",
    "Caused by:",
    "FATAL",
    "ERROR",
    "Exit code",
    "Traceback (most recent call last)",
)


@dataclass
class RawLogPayload:
    source_type: str  # "databricks_run" | "file" | "directory" | "stdin"
    source_ref: str
    raw_text: str
    platform_hint: str | None = None
    metadata: dict[str, str] = field(default_factory=dict)


def _read_tail(path: Path, max_bytes: int = MAX_BYTES_PER_FILE) -> str:
    size = path.stat().st_size
    with path.open("rb") as f:
        if size > max_bytes:
            f.seek(size - max_bytes)
        data = f.read()
    return data.decode("utf-8", errors="replace")


# --- Leg 1: Databricks Native (Jobs API) ---

def ingest_databricks_run(run_id: int, settings: Settings) -> RawLogPayload:
    client = WorkspaceClient(
        host=settings.databricks_host,
        token=settings.databricks_token,
    )

    run = client.jobs.get_run(run_id=run_id)
    target_runs: list[tuple[str, int]] = []

    if run.tasks:
        # Multi-task job: collect failed tasks (or all tasks if none marked failed)
        failed = [
            (t.task_key or str(t.run_id), t.run_id)
            for t in run.tasks
            if t.run_id is not None
            and t.state
            and t.state.result_state
            and t.state.result_state.value != "SUCCESS"
        ]
        target_runs = failed or [
            (t.task_key or str(t.run_id), t.run_id)
            for t in run.tasks
            if t.run_id is not None
        ]
    else:
        target_runs = [(run.run_name or str(run_id), run_id)]

    sections: list[str] = []
    for task_label, task_run_id in target_runs:
        output = client.jobs.get_run_output(run_id=task_run_id)
        parts = [f"=== Task: {task_label} (run_id={task_run_id}) ==="]

        if output.metadata and output.metadata.state and output.metadata.state.state_message:
            parts.append(f"State Message: {output.metadata.state.state_message}")
        if output.error:
            parts.append(f"Error:\n{output.error}")
        if output.error_trace:
            parts.append(f"Error Trace:\n{output.error_trace}")
        if output.logs:
            parts.append(f"Logs:\n{output.logs}")

        if len(parts) > 1:
            sections.append("\n\n".join(parts))

    combined = "\n\n".join(sections).strip()
    if not combined:
        raise ValueError(
            f"Databricks run {run_id} returned no error trace or log output. "
            "Check that the run failed and your PAT has 'jobs: Read' scope."
        )

    return RawLogPayload(
        source_type="databricks_run",
        source_ref=str(run_id),
        raw_text=combined,
        platform_hint="databricks",
        metadata={
            "run_name": run.run_name or "",
            "job_id": str(run.job_id or ""),
        },
    )


# --- Leg 2: Legacy / External Platforms (File, Folder, Stdin) ---

def ingest_file(file_path: str | Path) -> RawLogPayload:
    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"Log file not found: {path}")

    text = _read_tail(path).strip()
    if not text:
        raise ValueError(f"Log file is empty: {path}")

    return RawLogPayload(
        source_type="file",
        source_ref=str(path),
        raw_text=text,
        metadata={"filename": path.name},
    )


def _iter_candidate_logs(directory: Path) -> Iterable[Path]:
    allowed_ext = {".log", ".txt", ".out", ".err", ""}
    files = [
        p
        for p in directory.rglob("*")
        if p.is_file() and (p.suffix.lower() in allowed_ext or "stderr" in p.name.lower())
    ]
    # Prioritize stderr files first, then largest/most recent
    files.sort(
        key=lambda p: (
            0 if "stderr" in p.name.lower() or p.suffix.lower() == ".err" else 1,
            -p.stat().st_mtime,
        )
    )
    return files


def ingest_directory(dir_path: str | Path, max_files: int = 5) -> RawLogPayload:
    directory = Path(dir_path)
    if not directory.is_dir():
        raise NotADirectoryError(f"Log directory not found: {directory}")

    matched_sections: list[str] = []
    for path in _iter_candidate_logs(directory):
        if len(matched_sections) >= max_files:
            break
        text = _read_tail(path)
        if any(marker in text for marker in ERROR_MARKERS):
            rel = path.relative_to(directory)
            matched_sections.append(f"=== File: {rel} ===\n{text.strip()}")

    if not matched_sections:
        raise ValueError(
            f"No Spark/Java/Python error markers found in log files under: {directory}"
        )

    return RawLogPayload(
        source_type="directory",
        source_ref=str(directory),
        raw_text="\n\n".join(matched_sections),
        metadata={"files_matched": str(len(matched_sections))},
    )


def ingest_stdin() -> RawLogPayload:
    if sys.stdin.isatty():
        raise ValueError(
            "No piped input detected on stdin. Example: "
            "type error.log | spark-triage stdin"
        )

    text = sys.stdin.read().strip()
    if not text:
        raise ValueError("Piped stdin was empty.")

    return RawLogPayload(
        source_type="stdin",
        source_ref="stdin",
        raw_text=text,
    )
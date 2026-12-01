from __future__ import annotations

import re
from dataclasses import dataclass, field

from spark_triage.ingestion import RawLogPayload

MAX_CLEANED_CHARS = 4000
MAX_RAG_QUERY_CHARS = 550

# Ordered from most specific to most generic (EMR/Cloudera logs also contain YARN strings)
PLATFORM_PATTERNS: list[tuple[str, tuple[str, ...]]] = [
    (
        "emr",
        (
            r"elasticmapreduce",
            r"/mnt/var/log/hadoop",
            r"emrfs",
            r"Instance Fleet",
            r"Bootstrap action \d+ returned",
            r"j-[A-Z0-9]{10,}",
        ),
    ),
    (
        "cloudera",
        (
            r"cloudera",
            r"/opt/cloudera",
            r"\bCDH\b",
            r"\bCDP\b",
            r"cm_processes",
        ),
    ),
    (
        "k8s",
        (
            r"Pod status:\s*OOMKilled",
            r"io\.fabric8\.kubernetes",
            r"KubernetesClusterSchedulerBackend",
            r"spark-kubernetes",
            r"exit code 137\(SIGKILL",
        ),
    ),
    (
        "synapse",
        (
            r"azuresynapse",
            r"synapse\.azure",
            r"mssparkutils",
        ),
    ),
    (
        "databricks",
        (
            r"com\.databricks\.",
            r"dbfs:/",
            r"CLOUD_PROVIDER_LAUNCH_FAILURE",
            r"INIT_SCRIPT_FAILURE",
            r"\[DELTA_",
            r"\[INSUFFICIENT_PERMISSIONS\]",
            r"\[JVM_ATTRIBUTE_NOT_SUPPORTED\]",
            r"databricks\.sql\.io\.cloudFiles",
        ),
    ),
    (
        "yarn",
        (
            r"Container killed by YARN",
            r"org\.apache\.hadoop\.yarn",
            r"YarnScheduler",
            r"NodeManager",
            r"ApplicationMaster",
            r"application_\d{13}_\d{4}",
            r"container_e?\d+_\d+_\d+_\d+",
        ),
    ),
]

# Boilerplate JVM/Spark frames to collapse while keeping exception headers & user code
NOISY_FRAME_RE = re.compile(
    r"^\s*at\s+("
    r"java\.|javax\.|sun\.|jdk\.|scala\.|py4j\.|"
    r"org\.apache\.spark\.scheduler\.|"
    r"org\.apache\.spark\.rpc\.|"
    r"org\.apache\.spark\.util\.|"
    r"org\.apache\.spark\.deploy\.|"
    r"org\.apache\.spark\.sql\.catalyst\.|"
    r"org\.apache\.spark\.sql\.execution\.WholeStageCodegen|"
    r"org\.apache\.hadoop\.ipc\.|"
    r"io\.netty\."
    r")"
)

ANCHOR_LINE_RE = re.compile(
    r"(Caused by:|Exception\b|Error\b|FATAL\b|ERROR\b|"
    r"Exit code\s*(?:is\s*)?\d+|Container killed|OOMKilled|"
    r"Traceback \(most recent call last\):|"
    r"\[[A-Z][A-Z0-9_]{3,}(?:\.[A-Z0-9_]+)?\])"
)

CAUSED_BY_RE = re.compile(
    r"^\s*(?:Caused by:\s*)?("
    r"[a-zA-Z0-9_.$]+(?:Exception|Error)\b.*|"
    r"Container killed.*|"
    r"ExecutorLostFailure.*|"
    r"\[[A-Z][A-Z0-9_]{3,}(?:\.[A-Z0-9_]+)?\].*|"
    r"Cluster terminated.*|"
    r"Pod status:\s*OOMKilled.*"
    r")"
)

INFO_LINE_RE = re.compile(r"^\d{2,4}[-/]\d{2}[-/]\d{2}\s+\d{2}:\d{2}:\d{2}(?:[.,]\d+)?\s+(?:INFO|DEBUG)\b")

# Redaction rules: (category_name, compiled_regex, replacement)
# Preserves protocol schemes (s3a://, abfss://, jdbc:postgres://) so root cause context isn't lost.
SCRUB_RULES: list[tuple[str, re.Pattern[str], str]] = [
    (
        "databricks_token",
        re.compile(r"\bdapi[a-fA-F0-9]{20,}\b"),
        "<REDACTED_DBX_TOKEN>",
    ),
    (
        "aws_access_key",
        re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"),
        "<REDACTED_AWS_KEY>",
    ),
    (
        "secret_kv",
        re.compile(
            r"(?i)(\b(?:password|passwd|pwd|secret|api[_-]?key|access[_-]?key|token|sas[_-]?token|sig)\s*[:=]\s*)(['\"]?)[^\s,'\";&]+(\2)"
        ),
        r"\1\2<REDACTED_SECRET>\3",
    ),
    (
        "bearer_auth",
        re.compile(r"(?i)(Authorization\s*:\s*Bearer\s+)[^\s]+"),
        r"\1<REDACTED_TOKEN>",
    ),
    (
        "jdbc_url",
        re.compile(r"(jdbc:[a-zA-Z0-9_+-]+://)[^\s'\"<>]+"),
        r"\1<REDACTED_JDBC_HOST>",
    ),
    (
        "cloud_path",
        re.compile(r"\b(s3a?|abfss?|wasbs?|gs|dbfs)(://)[^\s'\"<>)\]]+"),
        r"\1\2<REDACTED_STORAGE_PATH>",
    ),
    (
        "aws_arn_account",
        re.compile(r"(arn:aws[a-z-]*:[a-z0-9-]+:[a-z0-9-]*:)\d{12}(:)"),
        r"\1<REDACTED_ACCOUNT>\2",
    ),
    (
        "kerberos_principal",
        re.compile(r"\b[a-zA-Z0-9._-]+(?:/[a-zA-Z0-9._-]+)?@[A-Z0-9.-]{3,}\b"),
        "<REDACTED_PRINCIPAL>",
    ),
    (
        "email",
        re.compile(r"\b[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}\b"),
        "<REDACTED_EMAIL>",
    ),
    (
        "ipv4",
        re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}(?::\d{2,5})?\b"),
        "<REDACTED_IP>",
    ),
]


@dataclass
class NormalizedLog:
    detected_platform: str
    cleaned_trace: str
    rag_query: str
    original_chars: int
    cleaned_chars: int
    redaction_counts: dict[str, int] = field(default_factory=dict)

    @property
    def reduction_pct(self) -> float:
        if self.original_chars == 0:
            return 0.0
        return max(0.0, (1.0 - self.cleaned_chars / self.original_chars) * 100.0)


def detect_platform(text: str, hint: str | None = None) -> str:
    if hint:
        return hint.lower()

    for platform, patterns in PLATFORM_PATTERNS:
        for pat in patterns:
            if re.search(pat, text, flags=re.IGNORECASE):
                return platform

    return "generic"


def scrub_sensitive_data(text: str) -> tuple[str, dict[str, int]]:
    redactions: dict[str, int] = {}
    scrubbed = text
    for name, pattern, replacement in SCRUB_RULES:
        scrubbed, count = pattern.subn(replacement, scrubbed)
        if count > 0:
            redactions[name] = count
    return scrubbed, redactions


def extract_error_windows(text: str, context_before: int = 3, context_after: int = 12) -> str:
    lines = text.splitlines()
    if not lines:
        return ""

    anchor_indices = [i for i, line in enumerate(lines) if ANCHOR_LINE_RE.search(line)]

    if not anchor_indices:
        # Fallback: drop pure INFO noise and take the tail of the log
        filtered = [ln for ln in lines if not INFO_LINE_RE.match(ln)]
        return "\n".join(filtered[-80:])

    # Merge overlapping context windows around error anchors
    windows: list[tuple[int, int]] = []
    for idx in anchor_indices:
        start = max(0, idx - context_before)
        end = min(len(lines) - 1, idx + context_after)
        if windows and start <= windows[-1][1] + 2:
            windows[-1] = (windows[-1][0], max(windows[-1][1], end))
        else:
            windows.append((start, end))

    kept_lines: list[str] = []
    skipped_frames = 0

    for w_idx, (start, end) in enumerate(windows):
        if w_idx > 0:
            kept_lines.append("... [log lines omitted] ...")
        for i in range(start, end + 1):
            line = lines[i]
            if INFO_LINE_RE.match(line) and not ANCHOR_LINE_RE.search(line):
                continue
            if NOISY_FRAME_RE.match(line):
                skipped_frames += 1
                continue
            if skipped_frames > 0:
                kept_lines.append(f"\t... ({skipped_frames} internal JVM/Spark frames omitted)")
                skipped_frames = 0
            kept_lines.append(line)

    if skipped_frames > 0:
        kept_lines.append(f"\t... ({skipped_frames} internal JVM/Spark frames omitted)")

    cleaned = "\n".join(kept_lines).strip()

    # Keep the tail if still over budget — final root causes usually sit near the bottom
    if len(cleaned) > MAX_CLEANED_CHARS:
        cleaned = "... [truncated earlier trace] ...\n" + cleaned[-MAX_CLEANED_CHARS:]

    return cleaned


def build_rag_query(cleaned_trace: str, detected_platform: str) -> str:
    """
    Build a concise search query prioritizing the innermost Caused by / exception
    lines so wrapper errors (e.g. Job aborted due to stage failure) don't drown
    out the true root cause in hybrid search.
    """
    caused_by_lines: list[str] = []
    exception_lines: list[str] = []

    for raw_line in cleaned_trace.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("Caused by:"):
            caused_by_lines.append(line)
        elif CAUSED_BY_RE.match(line):
            exception_lines.append(line)

    # Reverse Caused by so the innermost root cause comes first
    prioritized: list[str] = []
    seen: set[str] = set()
    for line in list(reversed(caused_by_lines)) + exception_lines:
        if line not in seen:
            seen.add(line)
            prioritized.append(line)

    if not prioritized:
        snippet = cleaned_trace[-MAX_RAG_QUERY_CHARS:]
    else:
        snippet = " | ".join(prioritized)[:MAX_RAG_QUERY_CHARS]

    if detected_platform != "generic":
        return f"platform:{detected_platform} {snippet}"[:MAX_RAG_QUERY_CHARS]
    return snippet


def normalize_log(payload: RawLogPayload) -> NormalizedLog:
    original_chars = len(payload.raw_text)

    # Detect platform BEFORE scrubbing so paths like dbfs:/ or /opt/cloudera remain visible
    platform = detect_platform(payload.raw_text, hint=payload.platform_hint)

    trimmed = extract_error_windows(payload.raw_text)
    scrubbed, redactions = scrub_sensitive_data(trimmed)
    rag_query = build_rag_query(scrubbed, platform)

    return NormalizedLog(
        detected_platform=platform,
        cleaned_trace=scrubbed,
        rag_query=rag_query,
        original_chars=original_chars,
        cleaned_chars=len(scrubbed),
        redaction_counts=redactions,
    )
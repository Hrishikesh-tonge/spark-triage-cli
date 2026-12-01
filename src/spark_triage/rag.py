from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path

from databricks.ai_search.client import AISearchClient

from spark_triage.config import Settings
from spark_triage.normalizer import NormalizedLog


@dataclass(frozen=True)
class RetrievedRunbook:
    error_id: str
    platform_scope: str
    technical_runbook: str
    business_translation: str
    score: float


def _platform_matches(platform_scope: str, detected_platform: str) -> bool:
    if not detected_platform or detected_platform == "generic":
        return False
    tags = {t.strip().lower() for t in platform_scope.split(",")}
    return detected_platform.lower() in tags


def retrieve_from_databricks(
    normalized: NormalizedLog,
    settings: Settings,
    top_k: int = 3,
) -> list[RetrievedRunbook]:
    client = AISearchClient(
        workspace_url=settings.databricks_host,
        personal_access_token=settings.databricks_token,
        disable_notice=True,
    )
    index = client.get_index(
        endpoint_name=settings.ai_search_endpoint,
        index_name=settings.ai_search_index,
    )

    # Fetch extra candidates so platform-aware re-ranking promotes exact platform matches
    fetch_k = max(top_k * 2, 6)
    res = index.similarity_search(
        query_text=normalized.rag_query,
        columns=[
            "error_id",
            "platform_scope",
            "technical_runbook",
            "business_translation",
        ],
        num_results=fetch_k,
        query_type="hybrid",
    )

    rows = res.get("result", {}).get("data_array", [])
    candidates: list[RetrievedRunbook] = []
    for row in rows:
        error_id, scope, tech_runbook, biz_translation, score = row
        boost = 0.03 if _platform_matches(str(scope), normalized.detected_platform) else 0.0
        candidates.append(
            RetrievedRunbook(
                error_id=str(error_id),
                platform_scope=str(scope),
                technical_runbook=str(tech_runbook),
                business_translation=str(biz_translation),
                score=float(score) + boost,
            )
        )

    candidates.sort(key=lambda r: r.score, reverse=True)
    return candidates[:top_k]


def retrieve_from_local_kb(
    normalized: NormalizedLog,
    kb_path: str | Path = "kb/spark_errors.json",
    top_k: int = 3,
) -> list[RetrievedRunbook]:
    """Lightweight keyword fallback for users running with --local (no Databricks AI Search)."""
    path = Path(kb_path)
    if not path.is_file():
        return []

    records = json.loads(path.read_text(encoding="utf-8"))
    query_tokens = set(re.findall(r"[a-z0-9_]{3,}", normalized.rag_query.lower()))
    if not query_tokens:
        return []

    scored: list[RetrievedRunbook] = []
    for r in records:
        doc_text = f"{r['error_id']} {r['error_signature']} {r['platform_scope']}".lower()
        doc_tokens = set(re.findall(r"[a-z0-9_]{3,}", doc_text))
        overlap = len(query_tokens & doc_tokens)
        if overlap == 0:
            continue
        score = overlap / max(len(query_tokens), 1)
        if _platform_matches(r["platform_scope"], normalized.detected_platform):
            score += 0.15
        scored.append(
            RetrievedRunbook(
                error_id=r["error_id"],
                platform_scope=r["platform_scope"],
                technical_runbook=r["technical_runbook"],
                business_translation=r["business_translation"],
                score=round(score, 4),
            )
        )

    scored.sort(key=lambda r: r.score, reverse=True)
    return scored[:top_k]
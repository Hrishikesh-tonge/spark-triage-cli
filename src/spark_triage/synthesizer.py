from __future__ import annotations

import json
import os
import re
from typing import Literal

from openai import OpenAI
from pydantic import BaseModel, Field

from spark_triage.config import Settings
from spark_triage.normalizer import NormalizedLog
from spark_triage.rag import RetrievedRunbook


class TriageReport(BaseModel):
    detected_platform: str = Field(
        description="Source execution platform (e.g., databricks, yarn, emr, cloudera, k8s, synapse, generic)"
    )
    error_category: str = Field(
        description="Short category such as Memory/OOM, Schema Drift, Delta Concurrency, Skew, Permissions, Network/JDBC"
    )
    confidence: Literal["high", "medium", "low"] = Field(
        description="Confidence based on stack trace clarity and runbook match"
    )
    matched_runbook_ids: list[str] = Field(
        default_factory=list,
        description="IDs of retrieved runbooks that were actually relevant to this failure",
    )

    # Engineering View
    root_cause_bullets: list[str] = Field(
        min_length=3,
        max_length=3,
        description="Exactly 3 concise, technical bullets explaining what failed, where, and why",
    )
    suggested_fix: str = Field(
        description="Concrete Spark config, SQL, PySpark code change, or operational fix tailored to the detected platform"
    )

    # Business Team View
    business_summary: str = Field(
        description="2-3 jargon-free sentences explaining why the data pipeline paused and reassuring on data integrity"
    )
    business_action_plan: str = Field(
        description="Plain-English explanation of how engineering is resolving the issue and preventing recurrence"
    )
    stakeholder_message_draft: str = Field(
        description="Copy-paste ready Slack/email update with [Pipeline/Report Name] and [Insert ETA] placeholders"
    )


SYSTEM_PROMPT = """You are a Principal Data Engineer triaging a failed Apache Spark / PySpark / SQL / Delta Lake job.
You produce BOTH an engineering diagnosis and a jargon-free business stakeholder update in one structured JSON response.

Rules:
1. Ground your diagnosis in the cleaned stack trace first. Use the retrieved runbooks when relevant, and ignore runbooks that do not match the actual error.
2. Tailor Spark configs and commands to the detected platform (e.g., spark.yarn.executor.memoryOverhead on YARN/EMR/Cloudera vs. Serverless/Unity Catalog fixes on Databricks).
3. If the trace contains wrapper errors (like "Job aborted due to stage failure"), focus on the innermost root cause.
4. For the Business Team fields, eliminate all technical jargon (no JVM, heap, YARN, shuffle, Delta log, exit codes, or stack traces). Explain business impact clearly and honestly.
5. Return ONLY valid JSON matching the exact schema below—no markdown fences, no commentary.

Required JSON schema:
{
  "detected_platform": "string",
  "error_category": "string",
  "confidence": "high | medium | low",
  "matched_runbook_ids": ["string"],
  "root_cause_bullets": ["bullet 1", "bullet 2", "bullet 3"],
  "suggested_fix": "string",
  "business_summary": "string",
  "business_action_plan": "string",
  "stakeholder_message_draft": "string"
}"""


def _format_runbooks(runbooks: list[RetrievedRunbook]) -> str:
    if not runbooks:
        return "No matching runbooks retrieved. Diagnose directly from the stack trace."

    blocks: list[str] = []
    for rb in runbooks:
        blocks.append(
            f"- error_id: {rb.error_id} (platforms: {rb.platform_scope}, score: {rb.score:.3f})\n"
            f"  technical_runbook: {rb.technical_runbook}\n"
            f"  business_translation_hint: {rb.business_translation}"
        )
    return "\n\n".join(blocks)


def _extract_json_text(raw_content: str) -> str:
    cleaned = raw_content.strip()
    fence_match = re.search(r"```(?:json)?\s*(\{.*\})\s*```", cleaned, flags=re.DOTALL)
    if fence_match:
        return fence_match.group(1)
    start = cleaned.find("{")
    end = cleaned.rfind("}")
    if start != -1 and end != -1 and end > start:
        return cleaned[start : end + 1]
    return cleaned


def synthesize_triage(
    normalized: NormalizedLog,
    runbooks: list[RetrievedRunbook],
    settings: Settings,
) -> TriageReport:
    # Allow optional LLM_BASE_URL / LLM_API_KEY overrides for forkers using OpenAI, Gemini, or Ollama
    base_url = os.getenv("LLM_BASE_URL", "").strip() or f"{settings.databricks_host}/serving-endpoints"
    api_key = os.getenv("LLM_API_KEY", "").strip() or settings.databricks_token

    client = OpenAI(api_key=api_key, base_url=base_url)

    user_prompt = (
        f"Detected Platform: {normalized.detected_platform}\n\n"
        f"=== RETRIEVED RUNBOOKS ===\n"
        f"{_format_runbooks(runbooks)}\n\n"
        f"=== CLEANED & SCRUBBED STACK TRACE ===\n"
        f"{normalized.cleaned_trace}"
    )

    messages = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": user_prompt},
    ]

    try:
        response = client.chat.completions.create(
            model=settings.llm_model,
            messages=messages,
            temperature=0.1,
            max_tokens=1100,
            response_format={"type": "json_object"},
        )
    except Exception:
        # Fallback for endpoints/models that reject response_format
        response = client.chat.completions.create(
            model=settings.llm_model,
            messages=messages,
            temperature=0.1,
            max_tokens=1100,
        )

    content = response.choices[0].message.content or ""
    json_text = _extract_json_text(content)
    data = json.loads(json_text)
    return TriageReport.model_validate(data)
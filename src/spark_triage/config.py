from __future__ import annotations

import os
from dataclasses import dataclass
from dotenv import load_dotenv


@dataclass(frozen=True)
class Settings:
    databricks_host: str
    databricks_token: str
    llm_model: str
    ai_search_endpoint: str
    ai_search_index: str


def load_settings(require_databricks: bool = True) -> Settings:
    load_dotenv()

    host = os.getenv("DATABRICKS_HOST", "").strip().rstrip("/")
    token = os.getenv("DATABRICKS_TOKEN", "").strip()
    llm_model = os.getenv("LLM_MODEL", "").strip()
    endpoint = os.getenv("AI_SEARCH_ENDPOINT", "spark-triage-endpoint").strip()
    index = os.getenv("AI_SEARCH_INDEX", "workspace.default.spark_errors_index").strip()

    if require_databricks:
        missing = [
            name
            for name, val in [
                ("DATABRICKS_HOST", host),
                ("DATABRICKS_TOKEN", token),
                ("LLM_MODEL", llm_model),
            ]
            if not val
        ]
        if missing:
            raise EnvironmentError(
                f"Missing required environment variables in .env: {', '.join(missing)}"
            )

    return Settings(
        databricks_host=host,
        databricks_token=token,
        llm_model=llm_model,
        ai_search_endpoint=endpoint,
        ai_search_index=index,
    )
"""Airflow DAG: Policy Documents JSON -> Bronze -> Silver -> Contract -> Embed (LiteLLM) -> Qdrant (every 10 min)."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowException, AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
PIPELINE_TOKEN = os.environ.get("PIPELINE_TOKEN", "")


def _call_pipeline_step(step: str, run_id: str, timeout: int = 180) -> dict:
    url = f"{PIPELINE_URL}/steps/{step}"
    payload = json.dumps({"airflow_run_id": run_id}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        method="POST",
        headers={
            "Authorization": f"Bearer {PIPELINE_TOKEN}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422:
            raise AirflowFailException(f"Document contract violation (HTTP 422) at step={step}: {err_body}") from exc
        raise AirflowException(f"Docs pipeline step={step} failed with HTTP {exc.code}: {err_body}") from exc


def run_docs_bronze(**context) -> bool:
    result = _call_pipeline_step("docs_bronze", context["run_id"])
    return bool(result.get("changed", False))


def run_step(step: str, **context) -> dict:
    return _call_pipeline_step(step, context["run_id"])


default_args = {
    "owner": "vin-day28",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=20),
}

with DAG(
    dag_id="day28_docs_qdrant",
    description="Policy docs JSON -> Delta Bronze/Silver -> Contract -> LiteLLM embed -> Qdrant",
    default_args=default_args,
    start_date=datetime(2026, 4, 1),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["day28", "rag", "qdrant"],
) as dag:
    docs_bronze = ShortCircuitOperator(
        task_id="docs_bronze",
        python_callable=run_docs_bronze,
    )

    docs_silver = PythonOperator(
        task_id="docs_silver",
        python_callable=run_step,
        op_kwargs={"step": "docs_silver"},
    )

    docs_contract = PythonOperator(
        task_id="docs_contract",
        python_callable=run_step,
        op_kwargs={"step": "docs_contract"},
        retries=0,
    )

    docs_embed = PythonOperator(
        task_id="docs_embed",
        python_callable=run_step,
        op_kwargs={"step": "docs_embed"},
    )

    docs_bronze >> docs_silver >> docs_contract >> docs_embed

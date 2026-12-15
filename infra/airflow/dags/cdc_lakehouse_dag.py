"""Airflow DAG: CDC -> Bronze -> Silver -> Contract -> Gold -> Publish (every minute).

Data never passes through Airflow; every task invokes an idempotent HTTP step on `pipeline:8000`.
- `cdc_to_bronze` short-circuits when `changed=false`.
- `contract_check` raises AirflowFailException on HTTP 422 (no retry), blocking Gold & Publish.
"""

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


def _call_pipeline_step(step: str, run_id: str, timeout: int = 120) -> dict:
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
            # Fail immediately without retry per ODCS contract policy
            raise AirflowFailException(f"Contract violation (HTTP 422) at step={step}: {err_body}") from exc
        raise AirflowException(f"Pipeline step={step} failed with HTTP {exc.code}: {err_body}") from exc


def run_bronze(**context) -> bool:
    result = _call_pipeline_step("bronze", context["run_id"])
    return bool(result.get("changed", False))


def run_step(step: str, **context) -> dict:
    return _call_pipeline_step(step, context["run_id"])


default_args = {
    "owner": "vin-day28",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
}

with DAG(
    dag_id="day28_cdc_lakehouse",
    description="CDC Kafka -> Bronze -> Silver -> ODCS Contract -> Gold -> Publish",
    default_args=default_args,
    start_date=datetime(2026, 4, 1),
    schedule="*/1 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["day28", "lakehouse", "cdc"],
) as dag:
    cdc_to_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze",
        python_callable=run_bronze,
    )

    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=run_step,
        op_kwargs={"step": "silver"},
    )

    contract_check = PythonOperator(
        task_id="contract_check",
        python_callable=run_step,
        op_kwargs={"step": "contract"},
        retries=0,
    )

    silver_to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=run_step,
        op_kwargs={"step": "gold"},
    )

    publish = PythonOperator(
        task_id="publish",
        python_callable=run_step,
        op_kwargs={"step": "publish"},
    )

    cdc_to_bronze >> bronze_to_silver >> contract_check >> silver_to_gold >> publish

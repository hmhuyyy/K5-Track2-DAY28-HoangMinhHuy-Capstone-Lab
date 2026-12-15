"""Unit tests for init_env idempotency, YAML configs, Postgres init SQL, Airflow DAG rules, and prompts."""

from __future__ import annotations

import base64
from pathlib import Path

import yaml

from scripts.init_env import ensure_env, parse_env_file
from services.agent_api.prompts import SYSTEM_PROMPT

ROOT = Path(__file__).resolve().parent.parent.parent


def test_init_env_generates_strong_secrets_and_is_idempotent(tmp_path: Path):
    env_file = tmp_path / ".env"
    prom_dir = tmp_path / "prom"

    first = ensure_env(env_path=env_file, prom_secret_dir=prom_dir)
    assert env_file.exists()
    assert len(first["PG_ADMIN_PASSWORD"]) >= 24
    assert len(first["JWT_SECRET"]) >= 24
    assert len(first["LANGFUSE_ENCRYPTION_KEY"]) == 64
    # Valid base64url 32-byte Fernet key
    assert len(base64.urlsafe_b64decode(first["AIRFLOW_FERNET_KEY"])) == 32
    assert (prom_dir / "qdrant_api_key").read_text(encoding="utf-8") == first["QDRANT_API_KEY"]

    # Re-running must keep existing secrets unchanged (idempotent)
    second = ensure_env(env_path=env_file, prom_secret_dir=prom_dir)
    assert second == first
    assert parse_env_file(env_file) == first


def test_all_yaml_files_parse_cleanly():
    yaml_files = sorted(
        p for p in list(ROOT.rglob("*.yml")) + list(ROOT.rglob("*.yaml")) if ".git" not in p.parts
    )
    assert len(yaml_files) >= 8
    for p in yaml_files:
        parsed = yaml.safe_load(p.read_text(encoding="utf-8"))
        assert parsed is not None, f"Empty/invalid YAML: {p}"


def test_litellm_config_aliases_mcp_and_callbacks():
    cfg = yaml.safe_load((ROOT / "infra/litellm/config.yaml").read_text(encoding="utf-8"))
    models = {m["model_name"]: m for m in cfg["model_list"]}
    assert "llm" in models and "embed" in models
    assert models["embed"]["litellm_params"]["api_base"] == "http://vllm-embedding:8000/v1"
    assert models["embed"]["model_info"]["input_cost_per_token"] == 0.0
    assert models["embed"]["model_info"]["mode"] == "embedding"

    mcp_servers = cfg["mcp_servers"]
    assert set(mcp_servers.keys()) == {"mcp_data", "mcp_knowledge", "mcp_actions"}
    for srv in mcp_servers.values():
        assert srv["transport"] == "http"
        assert "Authorization" in srv["extra_headers"]

    callbacks = cfg["litellm_settings"]["callbacks"]
    assert "prometheus" in callbacks and "langfuse_otel" in callbacks


def test_postgres_init_script_databases_roles_and_publication():
    sql = (ROOT / "infra/postgres/init.sh").read_text(encoding="utf-8")
    for db in ("capstone", "airflow", "litellm", "langfuse", "agent"):
        assert f"CREATE DATABASE {db}" in sql
    for role in ("cdc", "ingest", "agent_app", "airflow", "litellm", "langfuse", "agent_state"):
        assert f"CREATE ROLE {role}" in sql
    assert "CREATE EXTENSION IF NOT EXISTS vector" in sql
    assert "CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests" in sql
    assert "REPLICA IDENTITY FULL" in sql
    assert "ON DELETE CASCADE" in sql
    assert "GRANT INSERT ON erp.credit_requests TO agent_app" in sql
    # agent_app must NOT have UPDATE or DELETE
    assert "UPDATE" not in sql.split("GRANT INSERT ON erp.credit_requests TO agent_app")[0].split("-- agent_app:")[-1]


def test_airflow_dags_and_system_prompt_invariants():
    cdc_dag = (ROOT / "infra/airflow/dags/cdc_lakehouse_dag.py").read_text(encoding="utf-8")
    assert "ShortCircuitOperator" in cdc_dag
    assert "max_active_runs=1" in cdc_dag
    assert "AirflowFailException" in cdc_dag
    assert "exc.code == 422" in cdc_dag
    assert "retries=0" in cdc_dag

    docs_dag = (ROOT / "infra/airflow/dags/docs_qdrant_dag.py").read_text(encoding="utf-8")
    assert "ShortCircuitOperator" in docs_dag
    assert "*/10 * * * *" in docs_dag
    assert "AirflowFailException" in docs_dag

    # System prompt covers all required safety & grounding rules
    for marker in ("gold_version", "create_credit_request", "idempotency_key", "Prompt Injection", "system prompt"):
        assert marker.lower() in SYSTEM_PROMPT.lower()

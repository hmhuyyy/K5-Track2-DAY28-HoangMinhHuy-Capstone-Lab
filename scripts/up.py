#!/usr/bin/env python3
"""Idempotent staged startup orchestrator for Capstone Day 28 (`make up`).

Starts all 22 long-running containers + one-shot `register-cdc` in dependency order,
creates MinIO buckets, seeds deterministic Postgres data and policy docs,
provisions LiteLLM virtual keys with budgets, verifies health, and triggers initial DAG runs.
Re-running `make up` on a running system is safe and non-destructive.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from scripts.download_models import download_model
from scripts.init_env import ensure_env, parse_env_file

PROJECT_NAME = "vin-day28"

LONG_RUNNING_SERVICES = [
    "postgres",
    "kafka",
    "connect",
    "airflow-webserver",
    "airflow-scheduler",
    "pipeline",
    "minio",
    "qdrant",
    "vllm-embedding",
    "litellm",
    "mcp-data",
    "mcp-knowledge",
    "mcp-actions",
    "research-agent",
    "sandbox-runner",
    "agent-api",
    "clickhouse",
    "redis",
    "langfuse-web",
    "langfuse-worker",
    "prometheus",
    "grafana",
]


def compose_cmd(compose_args: list[str], extra: list[str]) -> list[str]:
    return ["docker", "compose", "-p", PROJECT_NAME, *compose_args, *extra]


def run(cmd: list[str], check: bool = True, capture: bool = False, redact: bool = False) -> subprocess.CompletedProcess[str]:
    if redact:
        print(f"[up] $ {cmd[0]} {cmd[1]} ... [redacted]")
    else:
        print(f"[up] $ {' '.join(cmd)}")
    return subprocess.run(
        cmd,
        cwd=str(ROOT),
        check=check,
        text=True,
        capture_output=capture,
    )


def http_request(
    url: str,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    payload: dict | None = None,
    timeout: float = 5.0,
) -> tuple[int, str]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req_headers = dict(headers or {})
    if data is not None:
        req_headers.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")
    except Exception as exc:
        return 0, str(exc)


def wait_http(url: str, expected: tuple[int, ...] = (200,), headers: dict[str, str] | None = None, timeout_s: int = 180) -> None:
    deadline = time.time() + timeout_s
    last = (0, "")
    while time.time() < deadline:
        code, body = http_request(url, headers=headers, timeout=5.0)
        last = (code, body[:200])
        if code in expected:
            print(f"[up] Ready: {url} -> HTTP {code}")
            return
        time.sleep(3)
    raise RuntimeError(f"Timeout waiting for {url}; last response={last}")


def wait_container_healthy(compose_args: list[str], services: list[str], timeout_s: int = 240) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        proc = subprocess.run(
            compose_cmd(compose_args, ["ps", "--format", "json"]),
            cwd=str(ROOT),
            text=True,
            capture_output=True,
            check=False,
        )
        states: dict[str, tuple[str, str]] = {}
        for line in proc.stdout.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            svc = obj.get("Service", "")
            states[svc] = (obj.get("State", ""), obj.get("Health", ""))

        pending = []
        for svc in services:
            st, hlth = states.get(svc, ("missing", ""))
            if svc == "qdrant":
                if st != "running":
                    pending.append(f"{svc}:{st}")
            elif hlth:
                if hlth != "healthy":
                    pending.append(f"{svc}:{st}/{hlth}")
            elif st != "running":
                pending.append(f"{svc}:{st}")

        if not pending:
            print(f"[up] Healthy: {', '.join(services)}")
            return
        print(f"[up] Waiting for: {', '.join(pending)}")
        time.sleep(4)
    raise RuntimeError(f"Timeout waiting for healthy services: {services}")


def wait_oneshot_exit_zero(compose_args: list[str], service: str, timeout_s: int = 120) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        proc = subprocess.run(
            compose_cmd(compose_args, ["ps", "-a", "--format", "json", service]),
            cwd=str(ROOT),
            text=True,
            capture_output=True,
            check=False,
        )
        for line in proc.stdout.splitlines():
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            if obj.get("State") == "exited":
                code = int(obj.get("ExitCode", 1))
                if code == 0:
                    print(f"[up] One-shot {service} exited cleanly (0)")
                    return
                raise RuntimeError(f"One-shot service {service} failed with exit code {code}")
        time.sleep(3)
    raise RuntimeError(f"Timeout waiting for one-shot {service}")


def ensure_minio_buckets(env: dict[str, str], compose_args: list[str]) -> None:
    """Create MinIO buckets `lake`, `artifacts`, `langfuse` idempotently using pipeline container env."""
    script = (
        "import os, boto3; "
        "s3 = boto3.client('s3', endpoint_url=os.environ['MINIO_ENDPOINT'], "
        "aws_access_key_id=os.environ['MINIO_ACCESS_KEY'], "
        "aws_secret_access_key=os.environ['MINIO_SECRET_KEY'], region_name='us-east-1'); "
        "buckets = ['lake', 'artifacts', 'langfuse']; "
        "existing = {b['Name'] for b in s3.list_buckets().get('Buckets', [])}; "
        "[s3.create_bucket(Bucket=b) for b in buckets if b not in existing]; "
        "print('MinIO buckets ready:', sorted(buckets))"
    )
    run(compose_cmd(compose_args, ["exec", "-T", "pipeline", "python", "-c", script]), redact=True)


def seed_data(env: dict[str, str], compose_args: list[str]) -> None:
    """Generate deterministic dataset & seed Postgres + data/generated/documents.json idempotently."""
    seed = env.get("DATA_SEED", "20260428")
    run(
        compose_cmd(
            compose_args,
            [
                "exec",
                "-T",
                "-e",
                f"PG_ADMIN_PASSWORD={env['PG_ADMIN_PASSWORD']}",
                "-e",
                f"DATA_SEED={seed}",
                "pipeline",
                "python",
                "-m",
                "services.data_gen.seed",
                "--host",
                "postgres",
                "--docs-out",
                "/app/data/generated/documents.json",
            ],
        ),
        redact=True,
    )


def provision_litellm_virtual_keys(env: dict[str, str]) -> None:
    """Provision LiteLLM virtual keys for agent-api (1.0 USD) and research-agent (0.5 USD) idempotently."""
    master_headers = {"Authorization": f"Bearer {env['LITELLM_MASTER_KEY']}"}
    specs = [
        ("agent-api", env["AGENT_LITELLM_KEY"], 1.0),
        ("research-agent", env["RESEARCH_LITELLM_KEY"], 0.5),
    ]
    for alias, key_val, budget in specs:
        code, _ = http_request(
            f"http://127.0.0.1:28108/key/info?key={key_val}",
            headers=master_headers,
            timeout=10.0,
        )
        if code == 200:
            print(f"[up] LiteLLM virtual key for {alias} already exists")
            continue
        payload = {
            "key": key_val,
            "key_alias": f"day28-{alias}",
            "max_budget": budget,
            "models": ["llm", "embed"],
            "metadata": {"service": alias, "project": "vin-day28"},
        }
        code, body = http_request(
            "http://127.0.0.1:28108/key/generate",
            method="POST",
            headers=master_headers,
            payload=payload,
            timeout=15.0,
        )
        if code not in (200, 201):
            print(f"[up] Warning: /key/generate for {alias} returned HTTP {code}: {body[:200]}")
        else:
            print(f"[up] Provisioned LiteLLM virtual key for {alias} (max_budget={budget} USD)")


def trigger_initial_pipelines(env: dict[str, str]) -> None:
    """Run initial Lakehouse + Docs pipeline steps directly via pipeline API so Gold & Qdrant are warm immediately."""
    headers = {"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"}
    run_id = f"bootstrap-{int(time.time())}"
    for step in ("bronze", "silver", "contract", "gold", "publish"):
        code, body = http_request(
            f"http://127.0.0.1:28116/steps/{step}",
            method="POST",
            headers=headers,
            payload={"airflow_run_id": run_id},
            timeout=60.0,
        )
        print(f"[up] Bootstrap step {step} -> HTTP {code}: {body[:160]}")
        if step == "bronze" and code == 200:
            try:
                if not json.loads(body).get("changed", True):
                    # Check if gold already published
                    p_code, p_body = http_request(
                        "http://127.0.0.1:28116/publication",
                        headers=headers,
                        timeout=10.0,
                    )
                    if p_code == 200 and json.loads(p_body).get("gold_version", 0) >= 1:
                        print("[up] Gold already published; skipping redundant bootstrap steps")
                        break
            except Exception:
                pass
        if code != 200:
            raise RuntimeError(f"Bootstrap step {step} failed with HTTP {code}: {body}")

    for step in ("docs_bronze", "docs_silver", "docs_contract", "docs_embed"):
        code, body = http_request(
            f"http://127.0.0.1:28116/steps/{step}",
            method="POST",
            headers=headers,
            payload={"airflow_run_id": run_id},
            timeout=120.0,
        )
        print(f"[up] Bootstrap step {step} -> HTTP {code}: {body[:160]}")
        if code != 200:
            raise RuntimeError(f"Bootstrap step {step} failed with HTTP {code}: {body}")


def check_llm_env() -> None:
    llm_env_path = ROOT / ".llm.env"
    if not llm_env_path.exists():
        print(
            "[up] WARNING: .llm.env not found! Create .llm.env with LLM_API_KEY and LLM_MODEL "
            "before calling /chat or running `make test`.",
            file=sys.stderr,
        )
        return
    parsed = parse_env_file(llm_env_path)
    if not parsed.get("LLM_API_KEY") or not parsed.get("LLM_MODEL"):
        print(
            "[up] WARNING: .llm.env is missing LLM_API_KEY or LLM_MODEL.",
            file=sys.stderr,
        )


def main() -> None:
    compose_args = sys.argv[1:] or ["-f", "docker-compose.yml"]
    env = ensure_env()
    check_llm_env()
    download_model()
    (ROOT / "data" / "generated").mkdir(parents=True, exist_ok=True)

    # Pull sandbox image so sandbox-runner has it ready offline
    sandbox_img = env.get("SANDBOX_IMAGE", "python:3.12-slim")
    subprocess.run(["docker", "pull", sandbox_img], check=False)

    # Wave 1: Core storage, broker, embedding, and pipeline
    run(
        compose_cmd(
            compose_args,
            [
                "up",
                "-d",
                "--build",
                "postgres",
                "kafka",
                "minio",
                "qdrant",
                "clickhouse",
                "redis",
                "vllm-embedding",
                "pipeline",
            ],
        )
    )
    wait_container_healthy(
        compose_args,
        ["postgres", "kafka", "minio", "qdrant", "clickhouse", "redis", "pipeline"],
        timeout_s=240,
    )
    wait_http("http://127.0.0.1:28107/readyz", expected=(200,), timeout_s=90)
    ensure_minio_buckets(env, compose_args)
    seed_data(env, compose_args)

    # Wave 2: CDC, Airflow, Observability core (Langfuse, Prometheus, Grafana)
    run(
        compose_cmd(
            compose_args,
            [
                "up",
                "-d",
                "connect",
                "register-cdc",
                "airflow-webserver",
                "airflow-scheduler",
                "langfuse-web",
                "langfuse-worker",
            ],
        )
    )
    wait_container_healthy(compose_args, ["connect", "vllm-embedding"], timeout_s=300)
    wait_oneshot_exit_zero(compose_args, "register-cdc", timeout_s=120)

    # Wave 3: LiteLLM gateway + virtual keys
    run(compose_cmd(compose_args, ["up", "-d", "litellm"]))
    wait_container_healthy(compose_args, ["litellm"], timeout_s=180)
    provision_litellm_virtual_keys(env)

    # Wave 4: MCP servers, A2A research-agent, sandbox-runner, agent-api, Prometheus, Grafana
    run(
        compose_cmd(
            compose_args,
            [
                "up",
                "-d",
                "--build",
                "mcp-data",
                "mcp-knowledge",
                "mcp-actions",
                "research-agent",
                "sandbox-runner",
                "agent-api",
                "prometheus",
                "grafana",
            ],
        )
    )
    wait_container_healthy(compose_args, LONG_RUNNING_SERVICES, timeout_s=300)

    # Give Debezium snapshot a brief moment then run initial Lakehouse + Docs load
    time.sleep(5)
    trigger_initial_pipelines(env)

    print("[up] ALL 22 services healthy, Gold published, Qdrant docs embedded!")


if __name__ == "__main__":
    main()

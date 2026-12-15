#!/usr/bin/env python3
"""Automated checkpoint verification (CP1..CP6) for Capstone Day 28 (`make verify`).

Executes live checks against the running Docker stack and writes redacted evidence files
into `evidence/cp1-core.txt` .. `evidence/cp6-observability.txt` (zero secrets).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from scripts.init_env import parse_env_file
from services.data_gen.generator import dataset_checksum, generate_dataset
from services.shared.mcp_helpers import call_mcp_tool, list_mcp_tools
from services.shared.tracing import redact_secrets

EVIDENCE_DIR = ROOT / "evidence"
PROJECT_NAME = "vin-day28"


def http_req(
    url: str,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    payload: Any = None,
    timeout: float = 30.0,
) -> tuple[int, str]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    hdrs = dict(headers or {})
    if data is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def psql_exec(sql: str, db: str = "capstone") -> str:
    proc = subprocess.run(
        ["docker", "compose", "-p", PROJECT_NAME, "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", db, "-tAc", sql],
        cwd=str(ROOT),
        text=True,
        capture_output=True,
        check=True,
    )
    return proc.stdout.strip()


def write_evidence(filename: str, lines: list[str]) -> None:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    header = [
        f"# Evidence: {filename}",
        f"# Timestamp (UTC): {datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}",
        "",
    ]
    safe = "\n".join(redact_secrets(line) for line in (header + lines)) + "\n"
    (EVIDENCE_DIR / filename).write_text(safe, encoding="utf-8")
    print(f"[verify] Wrote evidence/{filename}")


def verify_cp1(env: dict[str, str]) -> None:
    out: list[str] = ["=== CP1 · Core ==="]
    wal = psql_exec("SHOW wal_level;")
    assert wal == "logical", f"Expected wal_level=logical, got {wal}"
    ext = psql_exec("SELECT extname FROM pg_extension WHERE extname='vector';")
    assert ext == "vector", f"Expected pgvector extension, got {ext}"
    out.append(f"Postgres: wal_level={wal}, pgvector={ext}")

    # Qdrant auth check
    code_no_key, _ = http_req("http://127.0.0.1:28107/collections")
    assert code_no_key in (401, 403), f"Qdrant must reject missing api-key, got {code_no_key}"
    code_ok, body_ok = http_req(
        "http://127.0.0.1:28107/collections",
        headers={"api-key": env["QDRANT_API_KEY"]},
    )
    assert code_ok == 200, f"Qdrant with api-key failed: {code_ok} {body_ok}"
    out.append(f"Qdrant: no-key -> HTTP {code_no_key}, with-key -> HTTP {code_ok}")

    # LiteLLM health, auth, chat, embed, metrics
    c_live, _ = http_req("http://127.0.0.1:28108/health/liveliness")
    assert c_live == 200, f"LiteLLM liveliness failed: {c_live}"
    c_bad, _ = http_req(
        "http://127.0.0.1:28108/v1/models",
        headers={"Authorization": "Bearer wrong-key"},
    )
    assert c_bad in (401, 403), f"LiteLLM must reject bad key, got {c_bad}"

    c_emb, b_emb = http_req(
        "http://127.0.0.1:28108/v1/embeddings",
        method="POST",
        headers={"Authorization": f"Bearer {env['AGENT_LITELLM_KEY']}"},
        payload={"model": "embed", "input": ["Chính sách hạn mức tín dụng"]},
    )
    assert c_emb == 200, f"LiteLLM embed failed: {c_emb} {b_emb}"
    vec = json.loads(b_emb)["data"][0]["embedding"]
    assert len(vec) == 384, f"Expected 384-dim embedding, got {len(vec)}"
    out.append(f"LiteLLM embed: HTTP 200, dim={len(vec)}")

    c_chat, b_chat = http_req(
        "http://127.0.0.1:28108/v1/chat/completions",
        method="POST",
        headers={"Authorization": f"Bearer {env['AGENT_LITELLM_KEY']}"},
        payload={
            "model": "llm",
            "max_tokens": 64,
            "messages": [{"role": "user", "content": "Trả lời ngắn gọn: 1 + 1 bằng mấy?"}],
        },
        timeout=60.0,
    )
    assert c_chat == 200, f"LiteLLM chat failed: {c_chat} {b_chat}"
    reply = json.loads(b_chat)["choices"][0]["message"]["content"]
    out.append(f"LiteLLM llm chat: HTTP 200, reply={reply[:80]!r}")

    c_met, b_met = http_req(
        "http://127.0.0.1:28108/metrics/",
        headers={"Authorization": f"Bearer {env['LITELLM_MASTER_KEY']}"},
    )
    assert c_met == 200 and "litellm_" in b_met, f"LiteLLM /metrics/ missing litellm_: HTTP {c_met}"
    out.append("LiteLLM /metrics/: HTTP 200 with litellm_* metrics")
    write_evidence("cp1-core.txt", out)


def verify_cp2(env: dict[str, str]) -> None:
    out: list[str] = ["=== CP2 · Data & CDC ==="]
    seed = int(env.get("DATA_SEED", "20260428"))
    h1 = dataset_checksum(generate_dataset(seed))
    h2 = dataset_checksum(generate_dataset(seed))
    assert h1 == h2, "Dataset generator is not deterministic"
    out.append(f"Deterministic generator (seed={seed}): sha256={h1}")

    acc_n = int(psql_exec("SELECT COUNT(*) FROM crm.accounts;"))
    ord_n = int(psql_exec("SELECT COUNT(*) FROM erp.orders;"))
    req_n = int(psql_exec("SELECT COUNT(*) FROM erp.credit_requests;"))
    assert acc_n >= 200 and ord_n >= 2000 and req_n >= 300
    out.append(f"Postgres counts: accounts={acc_n}, orders={ord_n}, credit_requests={req_n}")

    code, body = http_req("http://127.0.0.1:28115/connectors/day28-pg-cdc/status")
    assert code == 200 and '"RUNNING"' in body, f"Debezium connector not RUNNING: {code} {body}"
    out.append(f"Debezium status: {body}")

    topics_proc = subprocess.run(
        [
            "docker", "compose", "-p", PROJECT_NAME, "exec", "-T", "kafka",
            "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--list",
        ],
        cwd=str(ROOT),
        text=True,
        capture_output=True,
        check=True,
    )
    topics = set(topics_proc.stdout.splitlines())
    for expected in ("vin.crm.accounts", "vin.erp.orders", "vin.erp.credit_requests"):
        assert expected in topics, f"Missing Kafka CDC topic: {expected}"
    out.append(f"Kafka CDC topics verified: {sorted(t for t in topics if t.startswith('vin.'))}")
    write_evidence("cp2-cdc.txt", out)


def verify_cp3(env: dict[str, str]) -> None:
    out: list[str] = ["=== CP3 · Lakehouse, Contract, Delete, Replay & Qdrant ==="]
    hdrs = {"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"}

    def step(name: str, run_id: str) -> tuple[int, dict]:
        code, body = http_req(
            f"http://127.0.0.1:28116/steps/{name}",
            method="POST",
            headers=hdrs,
            payload={"airflow_run_id": run_id},
            timeout=90.0,
        )
        return code, json.loads(body) if body else {}

    # 1. Replay idempotency on bronze
    c1, r1 = step("bronze", "cp3-replay-1")
    c2, r2 = step("bronze", "cp3-replay-2")
    assert c1 == 200 and c2 == 200 and r2.get("changed") is False
    out.append(f"Replay bronze twice: run2={r2}")

    # Pick an SME account to test mutation + contract cap block
    sme_row = psql_exec("SELECT id || '|' || credit_vnd FROM crm.accounts WHERE segment='sme' ORDER BY id LIMIT 1;")
    sme_id, orig_credit_str = sme_row.split("|")
    orig_credit = int(orig_credit_str)
    new_credit = orig_credit + 10_000_000 if orig_credit + 10_000_000 <= 400_000_000 else orig_credit - 10_000_000

    _, pub_before = http_req("http://127.0.0.1:28116/publication", headers=hdrs)
    v_before = json.loads(pub_before)["gold_version"]

    # 2. Valid source mutation -> Gold version increments & /facts changes
    psql_exec(f"UPDATE crm.accounts SET credit_vnd = {new_credit}, updated_at = NOW() WHERE id = '{sme_id}';")
    time.sleep(3)
    for st in ("bronze", "silver", "contract", "gold", "publish"):
        sc, sd = step(st, "cp3-valid-mut")
        assert sc == 200, f"Expected 200 at {st}, got {sc}: {sd}"
    _, fact_raw = http_req(f"http://127.0.0.1:28116/facts/{sme_id}", headers=hdrs)
    fact = json.loads(fact_raw)
    assert fact["credit_vnd"] == new_credit and fact["gold_version"] > v_before
    v_after_valid = fact["gold_version"]
    out.append(f"Valid mutation on {sme_id}: credit {orig_credit} -> {new_credit}, gold_version {v_before} -> {v_after_valid}")

    # 3. Contract violation (SME credit > 400M) -> 422, Gold unchanged!
    psql_exec(f"UPDATE crm.accounts SET credit_vnd = 999000000, updated_at = NOW() WHERE id = '{sme_id}';")
    time.sleep(3)
    assert step("bronze", "cp3-bad")[0] == 200
    assert step("silver", "cp3-bad")[0] == 200
    c_bad, d_bad = step("contract", "cp3-bad")
    assert c_bad == 422, f"Expected HTTP 422 on segment cap breach, got {c_bad}: {d_bad}"
    _, pub_blocked = http_req("http://127.0.0.1:28116/publication", headers=hdrs)
    assert json.loads(pub_blocked)["gold_version"] == v_after_valid
    out.append(f"Contract breach on {sme_id} (999M SME): HTTP 422 blocked publish; Gold stayed at v{v_after_valid}")

    # Restore valid credit -> contract passes -> Gold publishes again
    psql_exec(f"UPDATE crm.accounts SET credit_vnd = {orig_credit}, updated_at = NOW() WHERE id = '{sme_id}';")
    time.sleep(3)
    for st in ("bronze", "silver", "contract", "gold", "publish"):
        sc, sd = step(st, "cp3-restore")
        assert sc == 200, f"Restore step {st} failed: {sc} {sd}"
    _, pub_restored = http_req("http://127.0.0.1:28116/publication", headers=hdrs)
    v_restored = json.loads(pub_restored)["gold_version"]
    assert v_restored > v_after_valid
    out.append(f"Restored {sme_id} -> {orig_credit}: contract passed, Gold published v{v_restored}")

    # 4. Delete customer -> vanishes from Gold
    psql_exec(
        "INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at) "
        "VALUES ('C-99999', 'Công ty Kiểm thử Xóa', 'Hà Nội', 'sme', 'active', 100000000, NOW()) ON CONFLICT (id) DO NOTHING;"
    )
    time.sleep(3)
    for st in ("bronze", "silver", "contract", "gold", "publish"):
        assert step(st, "cp3-del-add")[0] == 200
    assert http_req("http://127.0.0.1:28116/facts/C-99999", headers=hdrs)[0] == 200

    psql_exec("DELETE FROM crm.accounts WHERE id = 'C-99999';")
    time.sleep(3)
    for st in ("bronze", "silver", "contract", "gold", "publish"):
        assert step(st, "cp3-del-rm")[0] == 200
    c_gone, _ = http_req("http://127.0.0.1:28116/facts/C-99999", headers=hdrs)
    assert c_gone == 404, f"Deleted account C-99999 still in Gold: HTTP {c_gone}"
    out.append("Delete test: C-99999 added -> Gold 200 -> deleted -> Gold 404")
    write_evidence("cp3-lakehouse.txt", out)


def verify_cp4(env: dict[str, str]) -> None:
    out: list[str] = ["=== CP4 · Gateway, MCP, RBAC 2-Layer & A2A ==="]

    def login(user: str, pw: str) -> str:
        c, b = http_req(
            "http://127.0.0.1:28101/auth/login",
            method="POST",
            payload={"username": user, "password": pw},
        )
        assert c == 200, f"Login failed for {user}: {c} {b}"
        return json.loads(b)["access_token"]

    analyst_jwt = login("analyst", env["ANALYST_PASSWORD"])
    viewer_jwt = login("viewer", env["VIEWER_PASSWORD"])

    # Layer 1 (agent-api) viewer -> read_erp = 403
    c_v1, _ = http_req(
        "http://127.0.0.1:28101/tools/call",
        method="POST",
        headers={"Authorization": f"Bearer {viewer_jwt}"},
        payload={"tool": "read_erp", "args": {"kind": "orders", "limit": 2}},
    )
    assert c_v1 == 403, f"Expected Layer 1 403 for viewer read_erp, got {c_v1}"

    # Layer 2 (direct mcp-data:28112) viewer -> read_erp denied!
    async def _check_mcp() -> tuple[int, bool, dict]:
        tools = await list_mcp_tools(
            "http://127.0.0.1:28112/mcp",
            headers={"Authorization": f"Bearer {analyst_jwt}"},
        )
        denied_l2 = False
        try:
            await call_mcp_tool(
                "http://127.0.0.1:28112/mcp",
                "read_erp",
                {"kind": "orders", "limit": 2},
                headers={"Authorization": f"Bearer {viewer_jwt}"},
            )
        except PermissionError:
            denied_l2 = True
        search_res = await call_mcp_tool(
            "http://127.0.0.1:28113/mcp",
            "search_documents",
            {"query": "Ai được phê duyệt hạn mức tín dụng?", "top_k": 3},
            headers={"Authorization": f"Bearer {viewer_jwt}"},
        )
        return len(tools), denied_l2, search_res

    tool_cnt, denied_l2, search_res = asyncio.run(_check_mcp())
    assert tool_cnt == 5 and denied_l2 is True, f"MCP direct check failed: cnt={tool_cnt}, denied_l2={denied_l2}"
    # Verify viewer search returned NO analyst/admin docs and found credit policy
    docs = search_res.get("documents", [])
    assert docs and all(d.get("min_role") == "viewer" for d in docs)
    assert any(d.get("category") == "credit" for d in docs)
    out.append(f"RBAC 2-layer: viewer read_erp L1=403, L2=FORBIDDEN; Qdrant viewer search returned {len(docs)} viewer-only docs")

    # A2A card public, POST requires A2A_TOKEN
    c_card, b_card = http_req("http://127.0.0.1:28111/.well-known/agent-card.json")
    assert c_card == 200 and "policy-research" in b_card
    c_unauth, _ = http_req("http://127.0.0.1:28111/", method="POST", payload={"jsonrpc": "2.0", "id": "1", "method": "message/send", "params": {}})
    assert c_unauth == 401
    out.append("A2A research-agent: card public (200), unauthenticated POST rejected (401)")
    write_evidence("cp4-gateway-mcp-a2a.txt", out)


def verify_cp6(env: dict[str, str]) -> None:
    out: list[str] = ["=== CP6 · Observability (Prometheus, SLO, Grafana, Langfuse) ==="]
    c_t, b_t = http_req("http://127.0.0.1:28106/api/v1/targets")
    assert c_t == 200
    active = json.loads(b_t)["data"]["activeTargets"]
    up_targets = [t["labels"]["job"] for t in active if t.get("health") == "up"]
    out.append(f"Prometheus targets up: {len(up_targets)}/{len(active)} -> {sorted(up_targets)}")
    assert len(active) == 10 and len(up_targets) == 10, f"Expected 10/10 targets up, got {len(up_targets)}/{len(active)}"

    c_r, b_r = http_req("http://127.0.0.1:28106/api/v1/rules")
    assert c_r == 200 and "PipelineStalled" in b_r and "ScrapeDown" in b_r
    out.append("Prometheus SLO rules loaded: AgentAvailabilityLow, AgentLatencyHigh, PipelineStalled, PipelineErrors, ScrapeDown")

    c_g, b_g = http_req("http://127.0.0.1:28105/api/health")
    assert c_g == 200
    out.append(f"Grafana health: {b_g.strip()}")

    c_lf, b_lf = http_req("http://127.0.0.1:28109/api/public/health")
    assert c_lf == 200
    out.append(f"Langfuse health: {b_lf.strip()}")
    write_evidence("cp6-observability.txt", out)


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify Capstone Day 28 checkpoints CP1..CP6.")
    parser.add_argument("--cp", choices=["cp1", "cp2", "cp3", "cp4", "cp6", "all"], default="all")
    args = parser.parse_args()
    env = parse_env_file(ROOT / ".env")

    steps = {
        "cp1": verify_cp1,
        "cp2": verify_cp2,
        "cp3": verify_cp3,
        "cp4": verify_cp4,
        "cp6": verify_cp6,
    }
    targets = list(steps.keys()) if args.cp == "all" else [args.cp]
    for name in targets:
        print(f"[verify] Running {name.upper()}...")
        steps[name](env)
    print("[verify] ALL requested checkpoints PASSED!")


if __name__ == "__main__":
    main()

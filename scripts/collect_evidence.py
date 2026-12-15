#!/usr/bin/env python3
"""Collect redacted live evidence for CP5 (sandbox, LiteLLM spend, Langfuse trace correlation) and status."""

from __future__ import annotations

import base64
import json
import subprocess
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from scripts.init_env import parse_env_file
from services.shared.tracing import redact_secrets


def http_json(url: str, method: str = "GET", headers: dict | None = None, payload: dict | None = None):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    hdrs = dict(headers or {})
    if data is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def main() -> None:
    env = parse_env_file(ROOT / ".env")
    llm_env = parse_env_file(ROOT / ".llm.env")

    tok = http_json(
        "http://127.0.0.1:28101/auth/login",
        "POST",
        payload={"username": "analyst", "password": env["ANALYST_PASSWORD"]},
    )["access_token"]

    probe = http_json(
        "http://127.0.0.1:28101/sandbox/probe",
        headers={"Authorization": f"Bearer {tok}"},
    )

    master_h = {"Authorization": f"Bearer {env['LITELLM_MASTER_KEY']}"}
    k_agent = http_json(f"http://127.0.0.1:28108/key/info?key={env['AGENT_LITELLM_KEY']}", headers=master_h)
    k_res = http_json(f"http://127.0.0.1:28108/key/info?key={env['RESEARCH_LITELLM_KEY']}", headers=master_h)

    # Pull spend & token metrics from Prometheus too
    prom_queries = {
        "litellm_spend_metric_total": "sum(litellm_spend_metric_total)",
        "litellm_input_tokens_total": "sum(litellm_input_tokens_metric_total)",
        "litellm_output_tokens_total": "sum(litellm_output_tokens_metric_total)",
        "agent_chats_total": "sum by (outcome) (day28_agent_chats_total)",
        "agent_tool_calls_total": "sum by (tool) (day28_agent_tool_calls_total)",
        "agent_tool_denied_total": "sum by (tool, role) (day28_agent_tool_denied_total)",
        "sandbox_runs_total": "sum by (outcome) (day28_sandbox_runs_total)",
        "a2a_tasks_total": "sum by (outcome) (day28_a2a_tasks_total)",
    }
    prom_summary: dict[str, object] = {}
    for label, expr in prom_queries.items():
        q = urllib.request.quote(expr)
        try:
            res = http_json(f"http://127.0.0.1:28106/api/v1/query?query={q}")
            prom_summary[label] = [
                {"metric": item.get("metric"), "value": item.get("value", [None, None])[1]}
                for item in res.get("data", {}).get("result", [])
            ]
        except Exception as exc:
            prom_summary[label] = f"error: {exc}"

    # Check Langfuse traces + traceparent correlation
    pk = env["LANGFUSE_INIT_PROJECT_PUBLIC_KEY"]
    sk = env["LANGFUSE_INIT_PROJECT_SECRET_KEY"]
    basic = base64.b64encode(f"{pk}:{sk}".encode("utf-8")).decode("ascii")
    lf_h = {"Authorization": f"Basic {basic}"}
    traces = http_json("http://127.0.0.1:28109/api/public/traces?limit=40", headers=lf_h).get("data", [])

    correlated_count = 0
    sample_trace_info: dict[str, object] = {}
    total_lf_cost = 0.0
    total_lf_in = 0
    total_lf_out = 0
    for t in traces:
        total_lf_cost += float(t.get("totalCost") or 0.0)
        usage = t.get("usage") or {}
        total_lf_in += int(usage.get("input") or 0)
        total_lf_out += int(usage.get("output") or 0)

    for t in traces[:15]:
        td = http_json(f"http://127.0.0.1:28109/api/public/traces/{t['id']}", headers=lf_h)
        obs = td.get("observations") or []
        obs_names = [str(o.get("name", "")) for o in obs]
        has_tool = any("TOOL:" in n or n == "CHAT" for n in obs_names)
        has_litellm = any("litellm" in n.lower() for n in obs_names)
        if has_tool and has_litellm:
            correlated_count += 1
            if not sample_trace_info:
                sample_trace_info = {
                    "trace_id": t["id"],
                    "name": t.get("name"),
                    "sessionId": t.get("sessionId"),
                    "observations": obs_names[:12],
                }
        elif has_tool and not sample_trace_info:
            sample_trace_info = {
                "trace_id": t["id"],
                "name": t.get("name"),
                "sessionId": t.get("sessionId"),
                "observations": obs_names[:12],
            }

    a_info = k_agent.get("info", {})
    r_info = k_res.get("info", {})
    lines = [
        "# Evidence: cp5-agent-sandbox.txt",
        f"# Timestamp (UTC): {datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}",
        "",
        "=== Sandbox Probe (GET /sandbox/probe) ===",
        json.dumps(probe, indent=2, ensure_ascii=False),
        "",
        "=== LLM Model & LiteLLM Virtual Key Spend ===",
        f"LLM_MODEL: {llm_env.get('LLM_MODEL', 'unknown')}",
        f"agent-api virtual key: spend={a_info.get('spend', 0)} USD / max_budget={a_info.get('max_budget')} USD",
        f"research-agent virtual key: spend={r_info.get('spend', 0)} USD / max_budget={r_info.get('max_budget')} USD",
        "",
        "=== Langfuse Trace & traceparent Correlation Summary ===",
        f"Recent traces fetched: {len(traces)}",
        f"Traces correlating agent-api spans + LiteLLM spans via traceparent (checked top 15): {correlated_count}/15",
        f"Langfuse observed cost across recent {len(traces)} traces: {total_lf_cost:.6f} USD (in={total_lf_in}, out={total_lf_out})",
        f"Sample trace: {json.dumps(sample_trace_info, ensure_ascii=False)}",
        "",
        "=== Prometheus Live Metrics Summary ===",
        json.dumps(prom_summary, indent=2, ensure_ascii=False),
    ]
    out_text = "\n".join(redact_secrets(line) for line in lines) + "\n"
    (ROOT / "evidence" / "cp5-agent-sandbox.txt").write_text(out_text, encoding="utf-8")
    print(out_text)

    # Also refresh evidence/status.txt cleanly
    ps = subprocess.run(["docker", "compose", "-p", "vin-day28", "ps", "-a"], cwd=str(ROOT), text=True, capture_output=True)
    stats = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"],
        cwd=str(ROOT),
        text=True,
        capture_output=True,
    )
    pub = http_json("http://127.0.0.1:28116/publication", headers={"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"})
    status_lines = [
        f"# Snapshot UTC: {datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}",
        "",
        "=== docker compose ps -a ===",
        ps.stdout.strip(),
        "",
        "=== docker stats --no-stream ===",
        stats.stdout.strip(),
        "",
        "=== Gold Publication ===",
        json.dumps(pub, indent=2, ensure_ascii=False),
        "",
    ]
    (ROOT / "evidence" / "status.txt").write_text("\n".join(status_lines), encoding="utf-8")
    print("[collect] Updated evidence/status.txt")


if __name__ == "__main__":
    main()

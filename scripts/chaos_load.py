#!/usr/bin/env python3
"""Bonus Chaos & Load Test harness with real latency/error measurements (`make chaos`).

1. Runs concurrent read/tool load against `agent-api` measuring p50/p95/p99 and error rate.
2. Runs controlled chaos injection: stops `pipeline` container, verifies Prometheus detects
   `up{job="pipeline"} == 0` / alert transition, restarts `pipeline`, verifies recovery.
Writes redacted results to `evidence/chaos-load.txt`.
"""

from __future__ import annotations

import concurrent.futures
import json
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from scripts.init_env import parse_env_file

PROJECT_NAME = "vin-day28"


def http_req(url: str, method: str = "GET", headers: dict | None = None, payload: dict | None = None, timeout: float = 15.0):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    hdrs = dict(headers or {})
    if data is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace"), time.perf_counter() - t0
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace"), time.perf_counter() - t0
    except Exception as exc:
        return 0, str(exc), time.perf_counter() - t0


def run_load_test(jwt_token: str, concurrency: int = 8, total_requests: int = 40) -> list[str]:
    headers = {"Authorization": f"Bearer {jwt_token}"}

    def worker(idx: int) -> tuple[int, float]:
        code, _, elapsed = http_req(
            "http://127.0.0.1:28101/tools/call",
            method="POST",
            headers=headers,
            payload={"tool": "query_gold", "args": {"view": "region_summary"}},
        )
        return code, elapsed

    t_start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        results = list(pool.map(worker, range(total_requests)))
    wall = time.perf_counter() - t_start

    latencies = sorted(r[1] for r in results)
    ok_count = sum(1 for r in results if r[0] == 200)
    err_count = total_requests - ok_count
    p50 = statistics.median(latencies)
    p95 = latencies[min(len(latencies) - 1, int(len(latencies) * 0.95))]
    p99 = latencies[min(len(latencies) - 1, int(len(latencies) * 0.99))]

    return [
        "=== Load Test (POST /tools/call -> query_gold region_summary) ===",
        f"Concurrency: {concurrency}, Total requests: {total_requests}, Wall time: {wall:.2f}s",
        f"Throughput: {total_requests / max(wall, 0.01):.2f} req/s, Success: {ok_count}/{total_requests}, Errors: {err_count}",
        f"Latency: p50={p50*1000:.1f}ms, p95={p95*1000:.1f}ms, p99={p99*1000:.1f}ms, max={max(latencies)*1000:.1f}ms",
    ]


def run_chaos_pipeline_restart() -> list[str]:
    lines = ["", "=== Chaos Test (Stop `pipeline` -> ScrapeDown detection -> Recover) ==="]
    subprocess.run(["docker", "compose", "-p", PROJECT_NAME, "stop", "pipeline"], cwd=str(ROOT), check=True)
    lines.append("Stopped container `pipeline`. Waiting up to 75s for Prometheus up{job='pipeline'} == 0...")

    detected_down = False
    for _ in range(15):
        code, body, _ = http_req("http://127.0.0.1:28106/api/v1/query?query=up%7Bjob%3D%22pipeline%22%7D")
        if code == 200:
            res = json.loads(body).get("data", {}).get("result", [])
            if res and res[0]["value"][1] == "0":
                detected_down = True
                break
        time.sleep(5)
    lines.append(f"Prometheus detected pipeline down (up==0): {detected_down}")

    subprocess.run(["docker", "compose", "-p", PROJECT_NAME, "start", "pipeline"], cwd=str(ROOT), check=True)
    recovered = False
    for _ in range(20):
        code, body, _ = http_req("http://127.0.0.1:28106/api/v1/query?query=up%7Bjob%3D%22pipeline%22%7D")
        if code == 200:
            res = json.loads(body).get("data", {}).get("result", [])
            if res and res[0]["value"][1] == "1":
                recovered = True
                break
        time.sleep(5)
    lines.append(f"Restarted `pipeline`, Prometheus recovered (up==1): {recovered}")
    assert detected_down and recovered, "Chaos pipeline detection/recovery failed"
    return lines


def main() -> None:
    env = parse_env_file(ROOT / ".env")
    code, body, _ = http_req(
        "http://127.0.0.1:28101/auth/login",
        method="POST",
        payload={"username": "analyst", "password": env["ANALYST_PASSWORD"]},
    )
    assert code == 200, f"Login failed: {code} {body}"
    token = json.loads(body)["access_token"]

    lines = [
        "# Chaos & Load Test Report",
        f"# Timestamp (UTC): {datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}",
        "",
    ]
    lines.extend(run_load_test(token))
    lines.extend(run_chaos_pipeline_restart())

    out_path = ROOT / "evidence" / "chaos-load.txt"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    print(f"\n[chaos] Saved -> {out_path}")


if __name__ == "__main__":
    main()

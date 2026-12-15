"""Static & configuration tests for sandbox hardening, docker-compose, Prometheus, Grafana, and security hygiene."""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml

from services.sandbox_runner.app import build_container_kwargs

ROOT = Path(__file__).resolve().parent.parent.parent


def test_sandbox_hardening_flags():
    kw_runc = build_container_kwargs("print(1+1)", runtime="runc")
    assert kw_runc["network_mode"] == "none"
    assert kw_runc["read_only"] is True
    assert kw_runc["cap_drop"] == ["ALL"]
    assert "no-new-privileges:true" in kw_runc["security_opt"]
    assert kw_runc["user"] == "65534:65534"
    assert kw_runc["pids_limit"] > 0
    assert kw_runc["mem_limit"] == kw_runc["memswap_limit"]
    assert "noexec" in kw_runc["tmpfs"]["/tmp"]
    assert kw_runc["command"][:3] == ["python", "-I", "-c"]
    assert "runtime" not in kw_runc

    kw_gvisor = build_container_kwargs("print(1+1)", runtime="runsc")
    assert kw_gvisor["runtime"] == "runsc"


def test_docker_compose_22_services_ports_mem_limits_and_networks():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    assert compose["name"] == "vin-day28"

    services = compose["services"]
    assert "register-cdc" in services
    assert services["register-cdc"]["restart"] == "no"

    long_running = [k for k in services if k != "register-cdc"]
    assert len(long_running) == 22, f"Expected 22 long-running services, got {len(long_running)}: {long_running}"

    # Every service MUST declare mem_limit, and every published port MUST bind strictly to 127.0.0.1:28101-28116
    seen_ports: set[int] = set()
    for name, cfg in services.items():
        assert cfg.get("mem_limit"), f"Service {name} is missing mem_limit"
        for port_spec in cfg.get("ports", []):
            m = re.match(r"^127\.0\.0\.1:(281\d\d):\d+$", str(port_spec))
            assert m, f"Port {port_spec!r} on {name} must bind 127.0.0.1:28101-28116"
            host_port = int(m.group(1))
            assert 28101 <= host_port <= 28116, f"Port {host_port} on {name} out of range 28101-28116"
            assert host_port not in seen_ports, f"Duplicate host port {host_port}"
            seen_ports.add(host_port)

    # vllm-embedding MUST be on internal `models` network only, no host ports
    vllm_cfg = services["vllm-embedding"]
    assert "ports" not in vllm_cfg
    assert vllm_cfg["networks"] == ["models"]
    assert compose["networks"]["models"]["internal"] is True
    assert compose["networks"]["sandbox-net"]["internal"] is True


def test_prometheus_10_targets_slo_and_grafana_12plus_panels():
    prom = yaml.safe_load((ROOT / "infra/prometheus/prometheus.yml").read_text(encoding="utf-8"))
    jobs = prom["scrape_configs"]
    assert len(jobs) == 10, f"Expected 10 Prometheus targets, got {len(jobs)}"

    litellm_job = next(j for j in jobs if j["job_name"] == "litellm")
    assert litellm_job["metrics_path"] == "/metrics/"

    qdrant_job = next(j for j in jobs if j["job_name"] == "qdrant")
    assert qdrant_job["authorization"]["credentials_file"]

    slo = yaml.safe_load((ROOT / "infra/prometheus/slo.yaml").read_text(encoding="utf-8"))
    alert_names = {
        rule["alert"]
        for grp in slo["groups"]
        for rule in grp["rules"]
        if "alert" in rule
    }
    assert {"AgentAvailabilityLow", "AgentLatencyHigh", "PipelineStalled", "PipelineErrors", "ScrapeDown"}.issubset(
        alert_names
    )

    dash = json.loads(
        (ROOT / "infra/grafana/provisioning/dashboards/json/day28-overview.json").read_text(encoding="utf-8")
    )
    assert len(dash["panels"]) >= 12


def test_odcs_contracts_at_least_15_sql_checks():
    spec = yaml.safe_load((ROOT / "contracts/silver_contracts.yaml").read_text(encoding="utf-8"))
    total = sum(len(ds.get("checks", [])) for ds in spec.get("datasets", []))
    assert total >= 15


def test_secret_hygiene_and_gitignore():
    gi = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    for must_ignore in (".env", ".llm.env", "models/"):
        assert must_ignore in gi

    # Ensure zero real API keys or private keys exist anywhere in tracked files
    # (mirrors the exact scanner in SUBMISSION.md)
    secret_re = re.compile(
        r"sk\x2dor\x2dv1-[A-Za-z0-9]{10,}|BEGIN (RSA|PRIVATE) KEY|sk\x2dant-[A-Za-z0-9]{10,}"
    )
    for path in ROOT.rglob("*"):
        if not path.is_file():
            continue
        rel = str(path.relative_to(ROOT)).replace("\\", "/")
        if rel.startswith((".git/", ".work/", "models/", "assets/", ".pytest_cache/")):
            continue
        if path.suffix in (".png", ".svg", ".pyc"):
            continue
        txt = path.read_text(encoding="utf-8", errors="ignore")
        assert not secret_re.search(txt), f"Possible secret found in {rel}"

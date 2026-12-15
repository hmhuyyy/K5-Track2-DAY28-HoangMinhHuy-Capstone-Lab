"""Hardened ephemeral Python sandbox runner (internal service on `sandbox-net`).

Spawns a brand-new ephemeral container per execution from a fixed image (`SANDBOX_IMAGE`) with:
- network_mode="none" (zero network egress/ingress)
- read_only=True root filesystem
- cap_drop=["ALL"] and security_opt=["no-new-privileges:true"]
- user="65534:65534" (nobody)
- pids_limit, mem_limit == memswap_limit, nano_cpus
- tmpfs /tmp with noexec,nosuid,size=32m
- automatic gVisor (`runsc`) detection on Linux, falling back cleanly to hardened `runc`
- hard timeout (~10s) and guaranteed container removal in `finally`
"""

from __future__ import annotations

import hmac
import logging
import os
import time
from typing import Any

try:
    import docker
except ImportError:  # pragma: no cover
    docker = None  # type: ignore[assignment]

from fastapi import Depends, FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

from services.shared.tracing import install_secret_redaction

logging.basicConfig(level=logging.INFO, format="%(asctime)s [sandbox-runner] %(levelname)s %(message)s")
install_secret_redaction()
log = logging.getLogger("sandbox-runner")

SANDBOX_TOKEN = os.environ.get("SANDBOX_TOKEN", "")
SANDBOX_IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
SANDBOX_TIMEOUT_SECONDS = int(os.environ.get("SANDBOX_TIMEOUT_SECONDS", "10"))
SANDBOX_MEM_LIMIT = os.environ.get("SANDBOX_MEM_LIMIT", "128m")
SANDBOX_PIDS_LIMIT = int(os.environ.get("SANDBOX_PIDS_LIMIT", "64"))
SANDBOX_NANO_CPUS = int(os.environ.get("SANDBOX_NANO_CPUS", "500000000"))

MAX_CODE_LEN = 8000
MAX_STDOUT_LEN = 4000
MAX_STDERR_LEN = 2000

SANDBOX_RUNS_TOTAL = Counter(
    "day28_sandbox_runs_total",
    "Total sandbox Python executions by outcome",
    ["outcome"],
)

app = FastAPI(title="Day 28 Sandbox Runner", version="1.0.0")


class RunRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=MAX_CODE_LEN)


def verify_sandbox_token(authorization: str | None = Header(default=None)) -> None:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization.removeprefix("Bearer ").strip()
    if not SANDBOX_TOKEN or not hmac.compare_digest(token, SANDBOX_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid sandbox token")


def detect_runtime(client: docker.DockerClient) -> str:
    """Return 'runsc' if gVisor is registered in Docker daemon, otherwise 'runc'."""
    try:
        info = client.info()
        runtimes = info.get("Runtimes") or {}
        if "runsc" in runtimes:
            return "runsc"
    except Exception as exc:
        log.warning("Could not query Docker runtimes: %s", exc)
    return "runc"


def build_container_kwargs(code: str, runtime: str | None = None) -> dict[str, Any]:
    """Construct strict hardened container creation arguments (caller cannot override image/mount/net)."""
    kwargs: dict[str, Any] = {
        "image": SANDBOX_IMAGE,
        "command": ["python", "-I", "-c", code],
        "network_mode": "none",
        "read_only": True,
        "cap_drop": ["ALL"],
        "security_opt": ["no-new-privileges:true"],
        "user": "65534:65534",
        "pids_limit": SANDBOX_PIDS_LIMIT,
        "mem_limit": SANDBOX_MEM_LIMIT,
        "memswap_limit": SANDBOX_MEM_LIMIT,
        "nano_cpus": SANDBOX_NANO_CPUS,
        "tmpfs": {"/tmp": "rw,noexec,nosuid,size=32m"},
        "environment": {"PYTHONDONTWRITEBYTECODE": "1", "PYTHONUNBUFFERED": "1", "HOME": "/tmp"},
        "detach": True,
        "stdin_open": False,
        "tty": False,
    }
    if runtime and runtime == "runsc":
        kwargs["runtime"] = "runsc"
    return kwargs


def _run_code_in_container(code: str, timeout_s: int = SANDBOX_TIMEOUT_SECONDS) -> dict[str, Any]:
    client = docker.from_env()
    selected_runtime = detect_runtime(client)
    kwargs = build_container_kwargs(code, runtime=selected_runtime)

    started = time.perf_counter()
    container = None
    timed_out = False
    exit_code = -1
    oom_killed = False
    actual_runtime = selected_runtime
    stdout_text = ""
    stderr_text = ""

    try:
        container = client.containers.create(**kwargs)
        container.start()
        try:
            result = container.wait(timeout=timeout_s)
            exit_code = int(result.get("StatusCode", -1))
        except Exception:
            timed_out = True
            exit_code = 137
            try:
                container.kill()
            except Exception:
                pass

        container.reload()
        attrs = container.attrs or {}
        state = attrs.get("State") or {}
        host_cfg = attrs.get("HostConfig") or {}
        oom_killed = bool(state.get("OOMKilled", False))
        actual_runtime = host_cfg.get("Runtime") or selected_runtime

        raw_out = container.logs(stdout=True, stderr=False) or b""
        raw_err = container.logs(stdout=False, stderr=True) or b""
        stdout_text = raw_out.decode("utf-8", errors="replace")[:MAX_STDOUT_LEN]
        stderr_text = raw_err.decode("utf-8", errors="replace")[:MAX_STDERR_LEN]
    finally:
        if container is not None:
            try:
                container.remove(force=True)
            except Exception as exc:
                log.warning("Failed to remove sandbox container: %s", exc)
        client.close()

    elapsed = round(time.perf_counter() - started, 3)
    return {
        "exit_code": exit_code,
        "timed_out": timed_out,
        "stdout": stdout_text,
        "stderr": stderr_text,
        "oom_killed": oom_killed,
        "runtime": actual_runtime,
        "seconds": elapsed,
    }


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe", dependencies=[Depends(verify_sandbox_token)])
def probe() -> dict[str, Any]:
    res = _run_code_in_container("import platform; print(platform.release())", timeout_s=10)
    kernel = (res["stdout"] or "").strip() or "unknown"
    return {
        "kernel": kernel,
        "runtime": res["runtime"],
        "image": SANDBOX_IMAGE,
        "hardening": {
            "network_mode": "none",
            "read_only": True,
            "cap_drop": "ALL",
            "no_new_privileges": True,
            "user": "65534:65534",
            "pids_limit": SANDBOX_PIDS_LIMIT,
            "mem_limit": SANDBOX_MEM_LIMIT,
            "tmpfs_noexec": True,
        },
    }


@app.post("/run", dependencies=[Depends(verify_sandbox_token)])
def run_python_code(req: RunRequest) -> dict[str, Any]:
    if not req.code.strip():
        raise HTTPException(status_code=400, detail="Code must not be empty")
    try:
        res = _run_code_in_container(req.code, timeout_s=SANDBOX_TIMEOUT_SECONDS)
        if res["timed_out"]:
            outcome = "timeout"
        elif res["exit_code"] == 0:
            outcome = "ok"
        else:
            outcome = "error"
        SANDBOX_RUNS_TOTAL.labels(outcome=outcome).inc()
        return res
    except Exception as exc:
        log.exception("Sandbox runner internal error")
        SANDBOX_RUNS_TOTAL.labels(outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc))

#!/usr/bin/env python3
"""Display live status, container health, RAM usage, and Gold publication version (`make status`)."""

from __future__ import annotations

import json
import subprocess
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from scripts.init_env import parse_env_file

PROJECT_NAME = "vin-day28"


def main() -> None:
    print("=== Containers (docker compose ps) ===")
    subprocess.run(["docker", "compose", "-p", PROJECT_NAME, "ps", "-a"], cwd=str(ROOT), check=False)

    print("\n=== Memory & CPU (docker stats --no-stream) ===")
    subprocess.run(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}",
        ],
        cwd=str(ROOT),
        check=False,
    )

    env = parse_env_file(ROOT / ".env")
    if env.get("PIPELINE_TOKEN"):
        try:
            req = urllib.request.Request(
                "http://127.0.0.1:28116/publication",
                headers={"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"},
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                pub = json.loads(resp.read().decode("utf-8"))
                print(f"\n=== Gold Publication ===\n{json.dumps(pub, indent=2, ensure_ascii=False)}")
        except Exception as exc:
            print(f"\n=== Gold Publication ===\nUnavailable: {exc}")


if __name__ == "__main__":
    main()

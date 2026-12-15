#!/usr/bin/env python3
"""Download the 384-dim multilingual embedding model into ./models for offline serving."""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MODEL_REPO = os.environ.get(
    "EMBEDDING_MODEL_REPO",
    "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2",
)
MODEL_DIR_NAME = os.environ.get(
    "EMBEDDING_MODEL_DIR",
    "paraphrase-multilingual-MiniLM-L12-v2",
)
TARGET_DIR = ROOT / "models" / MODEL_DIR_NAME


def is_downloaded(target: Path) -> bool:
    return (
        (target / "config.json").exists()
        and ((target / "model.safetensors").exists() or (target / "pytorch_model.bin").exists())
        and (target / "onnx" / "model.onnx").exists()
    )


def download_model() -> Path:
    if is_downloaded(TARGET_DIR):
        print(f"[models] Already present at {TARGET_DIR}")
        return TARGET_DIR

    TARGET_DIR.mkdir(parents=True, exist_ok=True)
    print(f"[models] Downloading {MODEL_REPO} -> {TARGET_DIR} ...")
    try:
        from huggingface_hub import snapshot_download
    except ImportError:
        print(
            "[models] ERROR: huggingface_hub is not installed. "
            "Install it with: pip install huggingface_hub",
            file=sys.stderr,
        )
        raise SystemExit(1)

    snapshot_download(
        repo_id=MODEL_REPO,
        local_dir=str(TARGET_DIR),
        ignore_patterns=["*.ot", "*.h5", "openvino/*", "onnx/model_O*.onnx", "onnx/model_q*.onnx"],
    )
    if not is_downloaded(TARGET_DIR):
        print(f"[models] ERROR: Download incomplete in {TARGET_DIR}", file=sys.stderr)
        raise SystemExit(1)
    print(f"[models] Ready at {TARGET_DIR}")
    return TARGET_DIR


if __name__ == "__main__":
    download_model()

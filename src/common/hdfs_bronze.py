"""Shared Bronze layer helper: persist raw API payloads locally and mirror to HDFS."""
from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
BRONZE_LOCAL_ROOT = PROJECT_ROOT / "data" / "bronze"
GOLD_LOCAL_ROOT = PROJECT_ROOT / "data" / "gold"
HDFS_BRONZE_ROOT = "/cryptopulse/bronze"


def save_gold_json(relative_path: str, payload: Any) -> Path:
    """Write a Gold JSON snapshot cleanly under data/gold."""
    path = GOLD_LOCAL_ROOT / relative_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, default=str), encoding="utf-8")
    return path


def local_bronze_path(relative_path: str) -> Path:
    """Return local path inside data/bronze for caching/resumable downloads."""
    return BRONZE_LOCAL_ROOT / relative_path


def load_cached_json(relative_path: str) -> Any | None:
    """Load previously saved Bronze JSON if present on disk."""
    path = local_bronze_path(relative_path)
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def save_bronze_json(relative_path: str, payload: Any, upload_hdfs: bool = True) -> Path:
    """Write raw JSON payload to local Bronze directory and mirror to HDFS Bronze."""
    path = local_bronze_path(relative_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(payload, ensure_ascii=False, default=str)
    path.write_text(raw, encoding="utf-8")

    if upload_hdfs:
        hdfs_path = f"{HDFS_BRONZE_ROOT}/{relative_path.lstrip('/')}"
        hdfs_dir = hdfs_path.rsplit("/", 1)[0]
        try:
            subprocess.run(
                ["docker", "exec", "namenode", "hdfs", "dfs", "-mkdir", "-p", hdfs_dir],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=15,
            )
            subprocess.run(
                ["docker", "exec", "-i", "namenode", "hdfs", "dfs", "-put", "-f", "-", hdfs_path],
                input=raw.encode("utf-8"),
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=30,
            )
        except (OSError, subprocess.SubprocessError):
            pass
    return path

"""Workdir + environment configuration.

V20 equivalents:
- The four DSCCNFG/DSCDONL/DSCEXTR/DSCWH libraries → subdirs of one workdir.
- The macro vars set in dsc_download.sas (DSC_TENANT_ID, DSC_SECRET_KEY,
  DSC_SCHEMA_VERSION, etc.) → env vars loaded from .env.

Workdir layout:
    <workdir>/
      state.db                         # SQLite (the DSCCNFG equivalent)
      downloads/<mart>/                # raw .gz files (DSCDONL equivalent)
      schema/udm_v<n>.json             # cached schema sidecar (all marts)
      logs/                            # per-run logs

Single-tenant per workdir is a deliberate choice — see
specs/udm-downloader-decisions-to-confirm.md.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from udm_downloader._utils import normalize_gateway


# Env-var names. Kept centralized so tests/scripts agree on spelling.
# We deliberately match the names that CI360Client already uses
# (lib/api_client.py reads CI360_TENANT_ID, CI360_ACCESS_POINT_SECRET,
# CI360_GATEWAY_HOST) so customers don't need to duplicate credentials
# in their .env.
ENV_WORKDIR = "UDM_WORKDIR"
ENV_SCHEMA_VERSION = "UDM_SCHEMA_VERSION"
ENV_TENANT_ID = "CI360_TENANT_ID"
ENV_SECRET_KEY = "CI360_ACCESS_POINT_SECRET"
ENV_GATEWAY = "CI360_GATEWAY_HOST"
ENV_AGENT_NAME = "CI360_AGENT_NAME"  # V20's DSC_AGENT_NAME

DEFAULT_WORKDIR = "./udm_data"
DEFAULT_AGENT_NAME = "ci360_agent"


@dataclass(frozen=True)
class WorkdirConfig:
    """Resolved workdir paths + tenant config.

    All paths are absolute. Subdirectories are created lazily by
    `resolve_workdir`; if you instantiate this dataclass directly,
    the caller is responsible for ensuring directories exist.
    """

    root: Path
    state_db: Path
    downloads_dir: Path
    schema_dir: Path
    logs_dir: Path
    schema_version: str
    tenant_id: str
    secret_key: str
    gateway: str
    agent_name: str

    def mart_dir(self, mart: str) -> Path:
        """Per-mart download subdirectory. Created on first access."""
        d = self.downloads_dir / mart
        d.mkdir(parents=True, exist_ok=True)
        return d


def load_env(extra_paths: Optional[list[Path]] = None) -> None:
    """Populate os.environ from .env files (idempotent — uses setdefault).

    Search order (first hit wins per key):
      1. ./.env in the current working directory
      2. <package root>/.env (next to udm_pipeline.py — where customers
         typically copy .env.example after extracting the package)
      3. Anything in `extra_paths`

    Lines like `KEY=value` or `KEY="value"` are honored. Comments and
    blanks are skipped. Missing files are silently ignored.
    """
    package_root = Path(__file__).resolve().parents[1]
    candidates = [Path.cwd() / ".env", package_root / ".env"]
    if extra_paths:
        candidates.extend(extra_paths)

    for env_file in candidates:
        if not env_file.exists():
            continue
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            value = value.strip().strip('"').strip("'")
            os.environ.setdefault(key.strip(), value)


def _required(key: str) -> str:
    val = os.environ.get(key, "").strip()
    if not val:
        raise RuntimeError(
            f"Required env var {key} is not set. "
            f"Define it in your .env or environment before running the downloader."
        )
    return val


def resolve_workdir(
    workdir: Optional[Path] = None,
    *,
    create: bool = True,
) -> WorkdirConfig:
    """Resolve workdir + env into a WorkdirConfig, creating subdirs as needed.

    Args:
        workdir: Explicit workdir path. If None, uses $UDM_WORKDIR or
            DEFAULT_WORKDIR ("./udm_data").
        create: When True (default), creates all subdirectories. Set to
            False for dry-run / inspection use cases.

    Required env vars: UDM_SCHEMA_VERSION, CI360_TENANT_ID,
    CI360_SECRET_KEY, CI360_GATEWAY.

    Optional env var: CI360_AGENT_NAME (defaults to "ci360_agent" — V20's
    standard value).

    Note: This routine does NOT call load_env() automatically — callers
    decide whether and when to source the .env. Scripts call load_env()
    first; tests typically populate os.environ directly.
    """
    if workdir is None:
        workdir = Path(os.environ.get(ENV_WORKDIR, DEFAULT_WORKDIR))
    workdir = workdir.expanduser().resolve()

    schema_version = _required(ENV_SCHEMA_VERSION)
    tenant_id = _required(ENV_TENANT_ID)
    secret_key = _required(ENV_SECRET_KEY)
    gateway = normalize_gateway(_required(ENV_GATEWAY))
    agent_name = os.environ.get(ENV_AGENT_NAME, DEFAULT_AGENT_NAME).strip()

    cfg = WorkdirConfig(
        root=workdir,
        state_db=workdir / "state.db",
        downloads_dir=workdir / "downloads",
        schema_dir=workdir / "schema",
        logs_dir=workdir / "logs",
        schema_version=schema_version,
        tenant_id=tenant_id,
        secret_key=secret_key,
        gateway=gateway,
        agent_name=agent_name,
    )

    if create:
        for d in (cfg.root, cfg.downloads_dir, cfg.schema_dir, cfg.logs_dir):
            d.mkdir(parents=True, exist_ok=True)

    return cfg

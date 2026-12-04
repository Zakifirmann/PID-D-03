"""Shared environment loader with precedence: .env.example < .env < os.environ."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Dict, Optional

from dotenv import dotenv_values, load_dotenv

DEFAULT_PROJECT_ROOT = Path(__file__).resolve().parents[2]


def load_env_map(
    project_root: Optional[Path] = None,
    include_os_environ: bool = True,
) -> Dict[str, str]:
    """Return merged env vars with .env.example < .env < os.environ precedence."""
    root = project_root if project_root is not None else DEFAULT_PROJECT_ROOT
    merged: Dict[str, str] = {}
    for candidate in (root / ".env.example", root / ".env"):
        if candidate.exists():
            for key, val in dotenv_values(candidate).items():
                if val is not None:
                    merged[str(key)] = str(val)
    if include_os_environ:
        for key, val in os.environ.items():
            merged[str(key)] = str(val)
    return merged


def apply_local_env_defaults(project_root: Optional[Path] = None) -> None:
    """Populate os.environ from .env then .env.example without overriding existing shell vars."""
    root = project_root if project_root is not None else DEFAULT_PROJECT_ROOT
    for candidate in (root / ".env", root / ".env.example"):
        if candidate.exists():
            load_dotenv(candidate, override=False)

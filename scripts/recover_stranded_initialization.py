#!/usr/bin/env python3
"""Thin executable entrypoint for the stranded-initialization maintenance command.

All orchestration lives in openorc.devtools.maintenance_stranded_initialization
so it stays importable and deterministically testable; this file only delegates.
Run only under the documented exclusive maintenance window (see
docs/self-hosting.md#offline-stranded-initialization-recovery) with the deployment's
locked environment: `.venv/bin/python scripts/recover_stranded_initialization.py`.
"""

from __future__ import annotations

import sys

from openorc.devtools.maintenance_stranded_initialization import main


def entrypoint() -> int:
    return main()


if __name__ == "__main__":
    sys.exit(entrypoint())

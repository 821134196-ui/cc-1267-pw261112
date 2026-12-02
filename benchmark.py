#!/usr/bin/env python3
"""Top-level entry point for the comparison benchmark: ``python3 benchmark.py``."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from harness.benchmark import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())

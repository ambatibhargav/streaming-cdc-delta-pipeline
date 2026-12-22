#!/usr/bin/env python3
"""Regenerate data/sample_events.jsonl deterministically (seed 42).

Usage:  python scripts/generate_sample_events.py
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from streaming_cdc.cli import main  # noqa: E402

if __name__ == "__main__":
    out = Path(__file__).resolve().parents[1] / "data" / "sample_events.jsonl"
    raise SystemExit(main(["generate", "--out", str(out)]))

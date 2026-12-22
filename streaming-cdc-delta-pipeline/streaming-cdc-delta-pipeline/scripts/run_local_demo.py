#!/usr/bin/env python3
"""Run the local micro-batch simulator over the sample events.

Usage:  python scripts/run_local_demo.py [--batch-size 8]
No Spark, no cloud account, no third-party packages required.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from streaming_cdc.cli import main  # noqa: E402

if __name__ == "__main__":
    sample = Path(__file__).resolve().parents[1] / "data" / "sample_events.jsonl"
    raise SystemExit(main(["run", "--input", str(sample), *sys.argv[1:]]))

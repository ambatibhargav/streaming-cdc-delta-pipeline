"""Make ``src/`` importable when running pytest from the repo root
without installing the package first (CI also installs it properly)."""

import sys
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

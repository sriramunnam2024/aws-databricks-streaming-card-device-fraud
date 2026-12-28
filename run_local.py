"""Run the card and device fraud streaming job against local JSONL replay."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.streaming_job import run_local_replay


def main() -> int:
    report = run_local_replay()
    print(json.dumps({k: report[k] for k in report if k != "examples"}, indent=2, default=str))
    print("examples:")
    print(json.dumps(report.get("examples", {}), indent=2, default=str))
    return 0 if report.get("passed") else 1


if __name__ == "__main__":
    raise SystemExit(main())

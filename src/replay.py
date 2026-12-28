"""Replay local JSONL files as time-ordered landing streams."""

from __future__ import annotations

import json
import shutil
from collections import defaultdict
from pathlib import Path


def load_jsonl(path: Path) -> list[dict]:
    rows: list[dict] = []
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def hour_key(timestamp: str) -> str:
    return timestamp[:13].replace(" ", "T")


def write_hourly_files(rows: list[dict], time_key: str, out_dir: Path) -> list[str]:
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    buckets: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        buckets[hour_key(row[time_key])].append(row)
    hours = sorted(buckets)
    for hour in hours:
        path = out_dir / f"{hour}.json"
        with path.open("w", encoding="utf-8") as handle:
            for row in buckets[hour]:
                handle.write(json.dumps(row) + "\n")
    return hours


def prepare_replay(project_root: Path, lake_root: Path) -> dict[str, list[str]]:
    payments = load_jsonl(project_root / "data/topics/payment_authorized.jsonl")
    signals = load_jsonl(project_root / "data/nosql/device_signal.jsonl")
    payments.sort(key=lambda row: (row["event_time"], row["payment_id"]))
    signals.sort(key=lambda row: (row["ingest_time"], row["signal_id"]))

    replay_payments = lake_root / "replay" / "payments"
    replay_signals = lake_root / "replay" / "device_signals"
    payment_hours = write_hourly_files(payments, "event_time", replay_payments)
    signal_hours = write_hourly_files(signals, "ingest_time", replay_signals)

    landing_payments = lake_root / "landing" / "payments"
    landing_signals = lake_root / "landing" / "device_signals"
    for path in (landing_payments, landing_signals):
        if path.exists():
            shutil.rmtree(path)
        path.mkdir(parents=True, exist_ok=True)

    return {
        "payment_hours": payment_hours,
        "signal_hours": signal_hours,
        "payment_count": [str(len(payments))],
        "signal_count": [str(len(signals))],
    }


def feed_hour(lake_root: Path, hour: str) -> None:
    payment_src = lake_root / "replay" / "payments" / f"{hour}.json"
    signal_src = lake_root / "replay" / "device_signals" / f"{hour}.json"
    if payment_src.exists():
        shutil.copy2(payment_src, lake_root / "landing" / "payments" / payment_src.name)
    if signal_src.exists():
        shutil.copy2(signal_src, lake_root / "landing" / "device_signals" / signal_src.name)

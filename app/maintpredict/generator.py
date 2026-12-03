"""Écrit des événements synthétiques dans PostgreSQL, source du CDC."""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg2
from psycopg2.extras import execute_values

from maintpredict.events import make_event, make_historical_events


INSERT_SQL = """
INSERT INTO public.sensor_events (
    id, run_id, machine_id, event_time, temperature_c, vibration_mm_s,
    pressure_bar, load_pct, operating_hours, failure_next_24h
) VALUES %s
"""


def database_connection():
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        raise RuntimeError("La variable DATABASE_URL est obligatoire.")
    return psycopg2.connect(database_url, connect_timeout=10)


def insert_events(events: list[dict[str, Any]]) -> int:
    with database_connection() as connection:
        with connection.cursor() as cursor:
            values = [
                (
                    event["id"],
                    event["run_id"],
                    event["machine_id"],
                    event["event_time"],
                    event["temperature_c"],
                    event["vibration_mm_s"],
                    event["pressure_bar"],
                    event["load_pct"],
                    event["operating_hours"],
                    event["failure_next_24h"],
                )
                for event in events
            ]
            execute_values(cursor, INSERT_SQL, values, page_size=1000)
    return len(events)


def write_expected_count(run_id: str, count: int) -> None:
    root = Path(os.environ.get("DATA_ROOT", "/data"))
    directory = root / "monitoring"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "expected_events.json"
    current = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    current[run_id] = count
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(current, indent=2), encoding="utf-8")
    os.replace(temporary, path)


def run_batch(count: int, run_id: str) -> int:
    inserted = insert_events(make_historical_events(count, run_id))
    write_expected_count(run_id, inserted)
    return inserted


def run_live(interval_seconds: float) -> None:
    if interval_seconds <= 0:
        raise ValueError("L'intervalle de génération doit être strictement positif.")
    index = 0
    while True:
        event = make_event(index, "live", datetime.now(timezone.utc))
        insert_events([event])
        index += 1
        time.sleep(interval_seconds)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("batch", "live"), required=True)
    parser.add_argument("--count", type=int, default=10000)
    parser.add_argument("--run-id", default="local-batch")
    args = parser.parse_args(argv)
    if args.mode == "live":
        run_live(float(os.environ.get("LIVE_EVENT_INTERVAL_SECONDS", "2")))
        return 0
    if args.count <= 0:
        parser.error("--count doit être strictement positif")
    inserted = run_batch(args.count, args.run_id)
    print("Événements insérés : %d (run_id=%s)" % (inserted, args.run_id))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
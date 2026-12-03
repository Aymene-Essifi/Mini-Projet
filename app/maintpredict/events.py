"""Génération déterministe d'événements synthétiques de capteurs."""

from __future__ import annotations

import math
import random
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4


def _failure_label(
    temperature: float,
    vibration: float,
    pressure: float,
    load: float,
    operating_hours: float,
) -> bool:
    score = (
        0.075 * (temperature - 80.0)
        + 0.42 * (vibration - 6.0)
        + 0.35 * (pressure - 6.0)
        + 0.035 * (load - 70.0)
        + 0.00002 * (operating_hours - 20000.0)
    )
    return score > 2.2


def make_event(
    index: int, run_id: str, event_time: datetime | None = None
) -> dict[str, Any]:
    """Construit un événement artificiel; les variables sont reproductibles."""
    rng = random.Random(index)
    temperature = round(rng.uniform(48.0, 112.0), 2)
    vibration = round(rng.uniform(0.4, 17.0), 2)
    pressure = round(rng.uniform(3.0, 9.0), 2)
    load = round(rng.uniform(25.0, 100.0), 2)
    hours = round(rng.uniform(100.0, 45000.0), 1)
    timestamp = event_time or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    return {
        "id": str(uuid4()),
        "run_id": run_id,
        "machine_id": "MACHINE-%03d" % (index % 80),
        "event_time": timestamp.astimezone(timezone.utc),
        "temperature_c": temperature,
        "vibration_mm_s": vibration,
        "pressure_bar": pressure,
        "load_pct": load,
        "operating_hours": hours,
        "failure_next_24h": _failure_label(temperature, vibration, pressure, load, hours),
    }


def make_historical_events(count: int, run_id: str) -> list[dict[str, Any]]:
    if count <= 0:
        raise ValueError("Le nombre d'événements doit être strictement positif.")
    now = datetime.now(timezone.utc)
    return [
        make_event(index, run_id, now - timedelta(seconds=(count - index) * 30))
        for index in range(count)
    ]


def failure_probability(event: dict[str, Any]) -> float:
    """Score logistique indicatif; il ne s'agit pas d'une probabilité calibrée."""
    score = (
        0.075 * (float(event["temperature_c"]) - 80.0)
        + 0.42 * (float(event["vibration_mm_s"]) - 6.0)
        + 0.35 * (float(event["pressure_bar"]) - 6.0)
        + 0.035 * (float(event["load_pct"]) - 70.0)
        + 0.00002 * (float(event["operating_hours"]) - 20000.0)
    )
    return 1.0 / (1.0 + math.exp(-score))
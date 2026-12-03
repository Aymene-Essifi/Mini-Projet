"""Enregistre le connecteur PostgreSQL Debezium dans Kafka Connect."""

from __future__ import annotations

import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def connector_config() -> dict:
    required = ("SOURCE_DB", "SOURCE_USER", "SOURCE_PASSWORD")
    missing = [key for key in required if not os.environ.get(key)]
    if missing:
        raise RuntimeError("Variables manquantes : " + ", ".join(missing))
    return {
        "name": "maintipredict-source",
        "config": {
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "tasks.max": "1",
            "database.hostname": "postgres",
            "database.port": "5432",
            "database.user": os.environ["SOURCE_USER"],
            "database.password": os.environ["SOURCE_PASSWORD"],
            "database.dbname": os.environ["SOURCE_DB"],
            "topic.prefix": "maintpredict",
            "plugin.name": "pgoutput",
            "slot.name": "maintipredict_slot",
            "publication.name": "maintipredict_publication",
            "publication.autocreate.mode": "filtered",
            "table.include.list": "public.sensor_events",
            "snapshot.mode": "initial",
            "tombstones.on.delete": "false",
            "key.converter": "org.apache.kafka.connect.json.JsonConverter",
            "key.converter.schemas.enable": "false",
            "value.converter": "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable": "false",
        },
    }


def register() -> None:
    base_url = os.environ.get("CONNECT_URL", "http://connect:8083").rstrip("/")
    config = connector_config()
    request = Request(
        base_url + "/connectors/" + config["name"] + "/config",
        data=json.dumps(config["config"]).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    last_error = None
    for attempt in range(30):
        try:
            with urlopen(request, timeout=10) as response:
                body = response.read().decode("utf-8")
                if response.status not in (200, 201):
                    raise RuntimeError(
                        "Kafka Connect a répondu %s : %s" % (response.status, body)
                    )
                print("Connecteur Debezium configuré : " + config["name"])
                return
        except HTTPError as error:
            last_error = RuntimeError(
                "Kafka Connect %s : %s"
                % (error.code, error.read().decode("utf-8", errors="replace"))
            )
        except (URLError, TimeoutError) as error:
            last_error = error
        if attempt < 29:
            time.sleep(2)
    raise RuntimeError("Impossible de configurer Debezium après 30 tentatives.") from last_error


if __name__ == "__main__":
    register()
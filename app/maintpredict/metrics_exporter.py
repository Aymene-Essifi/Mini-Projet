"""Expose les métriques du flux et du dernier lot à Prometheus."""

from __future__ import annotations

import json
import os
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path


ROOT = Path(os.environ.get("DATA_ROOT", "/data"))


def prometheus_metrics() -> str:
    stream_path = ROOT / "monitoring" / "stream_metrics.json"
    gold_path = ROOT / "monitoring" / "gold_metrics.json"
    stream = (
        json.loads(stream_path.read_text(encoding="utf-8"))
        if stream_path.exists()
        else {}
    )
    gold = (
        json.loads(gold_path.read_text(encoding="utf-8"))
        if gold_path.exists()
        else {}
    )
    last_event = float(stream.get("last_event_epoch", 0))
    values = {
        "maintipredict_events_processed_total": float(
            stream.get("processed_total", 0)
        ),
        "maintipredict_invalid_events_total": float(
            stream.get("invalid_total", 0)
        ),
        "maintipredict_event_lag_seconds": max(0.0, time.time() - last_event)
        if last_event
        else 0.0,
        "maintipredict_failure_rate": float(gold.get("failure_rate", 0)),
        "maintipredict_roc_auc": float(gold.get("model", {}).get("roc_auc", 0)),
        "maintipredict_quality_pass_rate": float(
            gold.get("quality", {}).get("rows_valid", 0)
            / max(1, gold.get("quality", {}).get("rows_received", 0))
        ),
    }
    return "".join(
        "# TYPE %s %s\n%s %s\n"
        % (
            name,
            "counter" if name.endswith("_total") else "gauge",
            name,
            value,
        )
        for name, value in values.items()
    )


class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        body = prometheus_metrics().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format_string, *args):
        return


def main() -> None:
    port = int(os.environ.get("METRICS_PORT", "9100"))
    server = HTTPServer(("0.0.0.0", port), MetricsHandler)
    print("Exporteur Prometheus en écoute sur le port %d" % port)
    server.serve_forever()


if __name__ == "__main__":
    main()

import unittest
from datetime import datetime, timezone

from maintpredict.events import failure_probability, make_event, make_historical_events


class SyntheticEventTests(unittest.TestCase):
    def test_event_has_valid_schema_and_deterministic_features(self):
        event_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
        first = make_event(12, "test-run", event_time)
        second = make_event(12, "test-run", event_time)

        self.assertEqual(
            set(first),
            {
                "id",
                "run_id",
                "machine_id",
                "event_time",
                "temperature_c",
                "vibration_mm_s",
                "pressure_bar",
                "load_pct",
                "operating_hours",
                "failure_next_24h",
            },
        )
        self.assertEqual(first["temperature_c"], second["temperature_c"])
        self.assertEqual(first["vibration_mm_s"], second["vibration_mm_s"])
        self.assertEqual(first["run_id"], "test-run")
        self.assertGreaterEqual(failure_probability(first), 0.0)
        self.assertLessEqual(failure_probability(first), 1.0)

    def test_historical_events_are_ordered_and_reject_nonpositive_count(self):
        events = make_historical_events(3, "history")
        self.assertEqual(len(events), 3)
        self.assertLess(events[0]["event_time"], events[1]["event_time"])
        self.assertEqual({event["run_id"] for event in events}, {"history"})
        with self.assertRaises(ValueError):
            make_historical_events(0, "empty")


if __name__ == "__main__":
    unittest.main()

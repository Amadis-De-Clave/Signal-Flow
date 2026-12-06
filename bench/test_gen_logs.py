import unittest
from datetime import datetime, timedelta, timezone

from gen_logs import generate


class GenerateLogsTest(unittest.TestCase):
    def test_seed_and_end_time_reproduce_recent_events(self):
        end = datetime(2026, 12, 6, 20, 0, 0, 123456, tzinfo=timezone.utc)
        events = generate(4000, 42, 0.3, ["checkout"], end)

        self.assertEqual(events, generate(4000, 42, 0.3, ["checkout"], end))
        for event in events:
            timestamp = datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00"))
            self.assertLessEqual(end - timedelta(minutes=5), timestamp)
            self.assertLess(timestamp, end)

    def test_default_timestamp_remains_reproducible(self):
        events = generate(2, 42, 0.3, ["checkout"])
        self.assertEqual(events[0]["timestamp"], "2026-01-01T00:00:00Z")
        self.assertEqual(events, generate(2, 42, 0.3, ["checkout"]))


if __name__ == "__main__":
    unittest.main()

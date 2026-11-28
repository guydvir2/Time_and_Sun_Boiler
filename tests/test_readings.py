"""Tap-temperature readings: save/delete, open API, checkpoint colours, heat-up test from the power log."""
import json
import os
from datetime import datetime

from boiler import readings
from tests.test_open_controls import OpenControlsTest
from tests.test_engine_safety import Base


def _power(s, *sessions):
    with open(s.power_file, "w") as f:
        for st, en, mins, cut in sessions:
            f.write(json.dumps({"start": st, "end": en, "minutes": mins, "kwh": 1, "peak_w": 3000, "cutoff": cut}) + "\n")


class ReadingsTest(Base):
    def setUp(self):
        super().setUp()
        self.s.power_file = os.path.join(self.tmp, "power.jsonl")

    def test_add_validate_delete(self):
        ok, _, rec = readings.add(self.s, 1, 42, now=datetime(2026, 11, 28, 16, 40))
        self.assertTrue(ok)
        self.assertFalse(readings.add(self.s, 9, 42)[0])
        self.assertFalse(readings.add(self.s, 1, 140)[0])
        self.assertFalse(readings.add(self.s, 1, "")[0])
        self.assertEqual(len(readings.load(self.s)), 1)
        self.assertTrue(readings.delete(self.s, rec["id"])[0])
        self.assertEqual(readings.load(self.s), [])
        self.assertFalse(readings.delete(self.s, "nope")[0])

    def test_heat_up_test_from_cutoff(self):
        readings.add(self.s, 1, 40, now=datetime(2026, 11, 28, 16, 40))
        _power(self.s, ("2026-11-28T17:00:00", "2026-11-28T17:50:00", 50, True))
        t = readings.heat_tests(self.s)
        self.assertEqual(t[0]["status"], "ok")
        self.assertEqual(t[0]["rate"], 0.6)                    # (70 - 40) / 50
        cp6 = next(c for c in readings.summary(self.s, datetime(2026, 11, 28, 18, 0))["checkpoints"] if c["id"] == 6)
        self.assertEqual((cp6["state"], cp6["count"]), ("done_today", 1))

    def test_heat_up_stopped_early_is_red(self):
        readings.add(self.s, 6, 40, now=datetime(2026, 11, 28, 16, 40))
        _power(self.s, ("2026-11-28T17:00:00", "2026-11-28T17:30:00", 30, False))
        cp6 = next(c for c in readings.summary(self.s, datetime(2026, 11, 28, 18, 0))["checkpoints"] if c["id"] == 6)
        self.assertEqual((cp6["state"], cp6["count"]), ("missed", 0))

    def test_windows_now_missed_logged(self):
        self.s.run2_at = "21:00"
        cps = lambda now: {c["id"]: c["state"] for c in readings.summary(self.s, now)["checkpoints"]}
        self.assertEqual(cps(datetime(2026, 11, 28, 6, 0))[5], "now")
        self.assertEqual(cps(datetime(2026, 11, 28, 8, 0))[5], "missed")
        self.assertEqual(cps(datetime(2026, 11, 28, 20, 30))[3], "now")
        readings.add(self.s, 3, 50, now=datetime(2026, 11, 28, 20, 30))
        self.assertEqual(cps(datetime(2026, 11, 28, 21, 30))[3], "done_today")


class ColdTapTest(Base):
    def test_cold_tap_any_time(self):
        cp = lambda: next(c for c in readings.summary(self.s, datetime(2026, 11, 28, 12))["checkpoints"] if c["id"] == 7)
        self.assertEqual(cp()["state"], "idle")                 # no window, never red
        self.assertTrue(readings.add(self.s, 7, 18.5, now=datetime(2026, 11, 28, 11))[0])
        self.assertEqual((cp()["state"], cp()["count"]), ("done_today", 1))


class ReadingsApiTest(OpenControlsTest):
    def test_open_without_password(self):
        code, j = self.post("/api/readings/add", {"cp": 1, "temp": 41})
        self.assertEqual(code, 200, j)
        rid = readings.load(self.s)[0]["id"]
        self.assertEqual(self.post("/api/readings/delete", {"id": rid})[0], 200)

    def test_needs_csrf(self):
        self.assertEqual(self.post("/api/readings/add", {"cp": 1, "temp": 41}, csrf=False)[0], 403)

    def test_bad_input(self):
        self.assertEqual(self.post("/api/readings/add", {"cp": 1})[0], 400)

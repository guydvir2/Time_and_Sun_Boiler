"""One limit per run, no split over two HA scripts, and no re-send after a partial start (Dec 2026)."""
import unittest
from datetime import datetime, time

from boiler import rolling, state, service
from boiler.drivers.homeassistant import HomeAssistantDriver
from tests.test_engine_safety import Base, FakeDT, D


class S:
    max_manual_minutes = 180; max_run = 120; run1_pct = 100; run2_at = "21:00"; min_run = 5
    run2_topup = 20; run2_after_h = 2; run2_on = True


class CapNote(unittest.TestCase):
    def plan(self, minutes):
        now = datetime(2026, 12, 5, 17, 30)
        p = rolling.new_plan(now.date())
        rolling.apply_estimate(p, minutes, 10, 80, datetime(2026, 12, 5, 16, 0), now, final=True)
        return rolling.sync_runs(p, S, "19:00", now)

    def test_long_day_is_capped_and_noted(self):
        p = self.plan(150)
        r1, r2 = p["runs"]
        self.assertEqual(r1["minutes"], 120)
        self.assertEqual(r2["minutes"], 50)                       # 30 left over + 20 top-up
        self.assertEqual(p["cap"], {"run1_need": 150, "max_run": 120, "dropped": 0})

    def test_normal_day_has_no_note(self):
        self.assertNotIn("cap", self.plan(80))


class OneScript(unittest.TestCase):
    def test_long_run_uses_script_1_only(self):
        class HS:
            ha_max_per_boiler = 120; ha_slider_1 = "input_number.b1"; ha_slider_2 = "input_number.b2"
            ha_script_1 = "boiler_1"; ha_script_2 = "boiler_2"
        d = HomeAssistantDriver.__new__(HomeAssistantDriver)
        d.s, calls = HS, []
        d._set_slider = lambda e, v: calls.append((e, v)) or True
        d._run_script = lambda n: calls.append(("script", n)) or True
        self.assertTrue(d.start(150))
        self.assertIn(("input_number.b1", 120), calls)
        self.assertIn(("script", "boiler_1"), calls)
        self.assertNotIn(("script", "boiler_2"), calls)


class NoResendAfterPartialStart(Base):
    def test_relay_on_after_failed_try_is_not_sent_again(self):
        sent = []
        drv = self.drivers[0]
        real = drv.start

        def flaky(minutes):
            sent.append(minutes)
            state._update(self.s, relay={"state": "ON", "since": FakeDT.cur.isoformat(timespec="seconds")})
            return False                                          # switched ON, but reported a failure
        drv.start = flaky
        try:
            self.run_day(datetime.combine(D, time(5)), datetime.combine(D, time(20)))
        finally:
            drv.start = real
        plan = state.load_plan(self.s)
        r1 = plan["runs"][0]
        self.assertEqual(r1["status"], "started")
        self.assertEqual(len([m for m in sent if m == r1["minutes"]]), 1)   # was ~5 sends before


if __name__ == "__main__":
    unittest.main()

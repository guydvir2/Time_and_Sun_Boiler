"""Home Assistant driver (the original behaviour).

HA's input_number slider caps at max_per_boiler minutes, so a longer run is split over two
sliders/scripts. The 2nd script is only started when there is overflow.
"""
import requests
from time import sleep

from .base import Driver


class HomeAssistantDriver(Driver):
    name = "homeassistant"

    def __init__(self, s):
        self.s = s
        self.base = f"http://{s.ha_ip}:{s.ha_port}/api/services"
        self.headers = {"Authorization": f"Bearer {s.ha_token}", "Content-Type": "application/json"}

    def problems(self):
        s, p = self.s, []
        if not s.ha_token:
            p.append("Home Assistant: no token (set env HA_TOKEN or [homeassistant] token in config.local.ini)")
        if not s.ha_ip:
            p.append("Home Assistant: no ip in config")
        for label, val in (("BOILER_1ST_ON_ENTITY_ID", s.ha_slider_1), ("BOILER_2ND_ON_ENTITY_ID", s.ha_slider_2),
                           ("RUN_SCRIPT_1ST_START_BOILER_ENTITY_ID", s.ha_script_1),
                           ("RUN_SCRIPT_2ND_START_BOILER_ENTITY_ID", s.ha_script_2)):
            if not val:
                p.append(f"Home Assistant: {label} missing in config")
        return p

    def check(self):
        """Is HA up, is the token accepted, and does the boiler slider exist? (read-only GETs)"""
        name, root = "Home Assistant", f"http://{self.s.ha_ip}:{self.s.ha_port}/api"
        issues = self.problems()
        if issues:
            return [{"name": name, "level": "red", "text": issues[0].replace("Home Assistant: ", "")}]
        try:
            r = requests.get(f"{root}/", headers=self.headers, timeout=5)
            if r.status_code == 401:
                return [{"name": name, "level": "red", "text": "Reachable, but the token is rejected"}]
            if not r.ok:
                return [{"name": name, "level": "red", "text": f"Error {r.status_code}"}]
            e = requests.get(f"{root}/states/{self.s.ha_slider_1}", headers=self.headers, timeout=5)
            if e.status_code == 404:
                return [{"name": name, "level": "red", "text": f"Connected, but {self.s.ha_slider_1} not found"}]
            return [{"name": name, "level": "green", "text": f"Connected ({self.s.ha_ip})"}]
        except requests.RequestException as ex:
            return [{"name": name, "level": "red", "text": f"Not reachable at {self.s.ha_ip}:{self.s.ha_port} ({type(ex).__name__})"}]

    def _post(self, path, payload, what):
        s = self.s
        for attempt in range(1, s.ha_retries + 1):
            try:
                r = requests.post(f"{self.base}/{path}", headers=self.headers, json=payload,
                                  timeout=s.request_timeout)
                if r.ok:
                    print(f"✅ HA: {what} (attempt {attempt})")
                    return True
                print(f"❌ HA: {what} failed (attempt {attempt}): {r.status_code} {r.text}")
                if r.status_code in (401, 403, 404):
                    return False                      # retrying will not help
            except Exception as e:
                print(f"❌ HA: {what} error (attempt {attempt}): {e}")
            if attempt < s.ha_retries:
                sleep(s.ha_retry_delay)
        return False

    def _set_slider(self, entity_id, value):
        value = max(0, min(int(value), self.s.ha_max_per_boiler))
        return self._post("input_number/set_value", {"entity_id": entity_id, "value": value},
                          f"slider {entity_id} -> {value}")

    def _run_script(self, name):
        return self._post("script/turn_on", {"entity_id": f"script.{name}"}, f"script {name}")

    def start(self, minutes: int) -> bool:
        """One run = one HA script. A run is never longer than the HA slider takes (Settings.max_run keeps it so);
        it used to be split over script 1 + script 2, and a failure in the second half made the engine re-send
        the whole start every 2 minutes (repeated switch-ons and notifications)."""
        s = self.s
        first = min(int(minutes), s.ha_max_per_boiler)
        if first < minutes:
            print(f"⚠️  HA: {minutes} min asked, the slider takes {s.ha_max_per_boiler}: running {first}")
        print(f"🏠 HA: boiler = {first} min")
        ok = self._set_slider(s.ha_slider_1, first)
        if ok and s.ha_slider_2:
            self._set_slider(s.ha_slider_2, 0)            # keep the 2nd slider empty; its result never fails the run
        return ok and self._run_script(s.ha_script_1)

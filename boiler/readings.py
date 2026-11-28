"""Manual tap-temperature readings (calibration plan, Nov 2026).

Six checkpoints, ranked by value. Each reading saves the time, the weather of that hour and the boiler state.
The heat-up test (#6) is worked out by itself: a reading at the end of sun (#1 or #6) followed later that day
by a heating session that ended at the thermostat cut-off gives the heater rate in °C per minute.

stored_data/readings.json: [{id, at, cp, temp, weather: {temp, clouds} | None, boiler: {...} | None}]
"""
import json
import os
import threading
import uuid
from datetime import datetime, timedelta, time

CUTOFF_C = 70.0              # the thermostat setting: the tank temperature when the element cuts off
_lock = threading.Lock()

# id, name, value class, how many readings are enough, what it gives
CHECKPOINTS = [
    {"id": 6, "name": "Heat-up test", "value": "Most valuable", "target": 2, "gives": "Heater rate, °C per minute"},
    {"id": 1, "name": "End of sun", "value": "Most valuable", "target": 15, "gives": "Real solar gain, sunny vs cloudy"},
    {"id": 3, "name": "After phase-1 showers", "value": "Mid", "target": 7, "gives": "What run 2 must cover"},
    {"id": 5, "name": "6 AM", "value": "Mid", "target": 5, "gives": "Overnight heat loss"},
    {"id": 7, "name": "Cold tap", "value": "Mid", "target": 5, "gives": "Real refill (inlet) temperature"},
    {"id": 4, "name": "After run 2 + showers", "value": "Less", "target": 5, "gives": "Was 55–60°C enough"},
    {"id": 2, "name": "End of run 1", "value": "Nice to have", "target": 2, "gives": "Confirms the 70°C cut-off"},
]
BY_ID = {c["id"]: c for c in CHECKPOINTS}


def _file(s):
    return os.path.join(s.stored_dir, "readings.json")


def load(s):
    try:
        with open(_file(s)) as f:
            data = json.load(f)
        return data if isinstance(data, list) else []
    except (FileNotFoundError, OSError, ValueError):
        return []


def _save(s, rows):
    os.makedirs(s.stored_dir, exist_ok=True)
    tmp = _file(s) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(rows, f, indent=1)
    os.replace(tmp, _file(s))


def _weather_now(s, now):
    import csv
    try:
        with open(os.path.join(s.stored_dir, f"{now.date()}.csv"), newline="") as f:
            for r in csv.DictReader(f):
                if int(r["time"][11:13]) == now.hour:
                    return {"temp": round(float(r["temp"]), 1), "clouds": round(float(r["clouds"]))}
    except (FileNotFoundError, OSError, KeyError, ValueError):
        pass
    return None


def add(s, cp, temp, now=None, monitor=None):
    now = now or datetime.now()
    try:
        cp, temp = int(cp), float(temp)
    except (TypeError, ValueError):
        return False, "Pick a checkpoint and enter a temperature", None
    if cp not in BY_ID:
        return False, "Unknown checkpoint", None
    if not 0 <= temp <= 100:
        return False, "Temperature must be between 0 and 100°C", None
    boiler = None
    if monitor is not None:
        try:
            snap = monitor.snapshot(now)
            boiler = {"state": snap["state"], "relay": snap["relay"]}
        except Exception:
            boiler = None
    rec = {"id": uuid.uuid4().hex[:10], "at": now.isoformat(timespec="seconds"), "cp": cp, "temp": round(temp, 1),
           "weather": _weather_now(s, now), "boiler": boiler}
    with _lock:
        rows = load(s)
        rows.append(rec)
        _save(s, rows)
    return True, f"Saved: {BY_ID[cp]['name']} {rec['temp']:g}°C", rec


def delete(s, rid):
    with _lock:
        rows = load(s)
        keep = [r for r in rows if r.get("id") != rid]
        if len(keep) == len(rows):
            return False, "Reading not found"
        _save(s, keep)
    return True, "Deleted"


# ----------------------------------------------------------------------------- heat-up tests (derived)

def _sessions(s):
    from .power import read_log
    out = []
    for r in read_log(s):
        try:
            out.append({"start": datetime.fromisoformat(r["start"]), "end": datetime.fromisoformat(r["end"]),
                        "minutes": float(r["minutes"]), "cutoff": r.get("cutoff")})
        except (KeyError, ValueError, TypeError):
            continue
    return out


def heat_tests(s, rows=None, sessions=None, now=None):
    """One result per end-of-sun reading (#1/#6) that has a heating session after it on the same day.
    {reading_id, date, start_temp, minutes, status: ok | partial | running, rate (°C/min, ok only)}"""
    rows = load(s) if rows is None else rows
    sessions = _sessions(s) if sessions is None else sessions
    now = now or datetime.now()
    out = []
    for r in rows:
        if r.get("cp") not in (1, 6):
            continue
        at = datetime.fromisoformat(r["at"])
        after = [x for x in sessions if x["start"] >= at - timedelta(minutes=5) and x["start"].date() == at.date()]
        if not after:
            continue
        x = min(after, key=lambda y: y["start"])
        res = {"reading_id": r["id"], "date": str(at.date()), "start_temp": r["temp"], "minutes": round(x["minutes"])}
        if x["cutoff"] is True and x["minutes"] > 0 and CUTOFF_C > r["temp"]:
            res.update(status="ok", rate=round((CUTOFF_C - r["temp"]) / x["minutes"], 2))
        else:
            res["status"] = "partial"         # stopped by the timer/user before the thermostat: not a full heat-up
        out.append(res)
    return out


# ----------------------------------------------------------------------------- windows + status

def _windows(s, day, sessions):
    """{cp: (open, close)} for today. #6 has no clock window: it is captured from the heating data."""
    from .tune import sun_hours
    w = {}
    if s.latitude is not None and s.longitude is not None:
        _, sset = sun_hours(s.latitude, s.longitude, day)
        base = datetime.combine(day, time(sset % 24))
        w[1] = (base - timedelta(minutes=30), base + timedelta(minutes=90))
    try:
        hh, mm = (int(x) for x in str(s.run2_at).split(":")[:2])
        r2 = datetime.combine(day, time(hh, mm))
        w[3] = (r2 - timedelta(minutes=60), r2)
        w[4] = (r2 + timedelta(minutes=60), datetime.combine(day, time(23, 59)))
    except (ValueError, TypeError):
        pass
    w[5] = (datetime.combine(day, time(5, 30)), datetime.combine(day, time(7, 30)))
    first = sorted((x for x in sessions if x["start"].date() == day and x["start"].hour >= 12), key=lambda y: y["start"])
    if first:
        w[2] = (first[0]["end"], first[0]["end"] + timedelta(minutes=45))
    return w


def summary(s, now=None):
    now = now or datetime.now()
    rows = load(s)
    sessions = _sessions(s)
    tests = heat_tests(s, rows, sessions, now)
    today = now.date()
    w = _windows(s, today, sessions)
    cps, suggest = [], None
    for c in CHECKPOINTS:
        cid = c["id"]
        if cid == 6:
            count = sum(1 for t in tests if t["status"] == "ok")
            todays = [t for t in tests if t["date"] == str(today)]
            pending = any(r["cp"] in (1, 6) and r["at"][:10] == str(today) for r in rows) and not todays
            if todays and todays[-1]["status"] == "ok":
                state, text = "done_today", f"Captured today: {todays[-1]['rate']}°C/min"
            elif todays:
                state, text = "missed", "Today's heating stopped before the cut-off: not a full heat-up"
            elif pending:
                state, text = "now", "Start reading saved: let the boiler heat to the cut-off"
            else:
                state, text = "idle", "Log the end-of-sun temperature, then heat fully to the cut-off"
        else:
            count = sum(1 for r in rows if r.get("cp") == cid)
            done_today = any(r.get("cp") == cid and r["at"][:10] == str(today) for r in rows)
            win = w.get(cid)
            if done_today:
                state, text = "done_today", "Logged today"
            elif win and win[0] <= now <= win[1]:
                state, text = "now", f"Take it now (until {win[1]:%H:%M})"
            elif win and now > win[1]:
                state, text = "missed", f"Missed today (window {win[0]:%H:%M}–{win[1]:%H:%M})"
            elif win:
                state, text = "idle", f"Today {win[0]:%H:%M}–{win[1]:%H:%M}"
            elif cid == 7:
                state, text = "idle", "Any time: cold tap fully open until the temperature stops falling"
            else:
                state, text = "idle", "No window today"
            if state == "now" and suggest is None:
                suggest = cid
        complete = count >= c["target"]
        if complete and state in ("missed", "idle"):
            state, text = "complete", "Enough readings"
        cps.append(dict(c, count=count, state=state, text=text, complete=complete))
    if suggest is None:
        suggest = 1
    tmap = {t["reading_id"]: t for t in tests}
    out_rows = []
    for r in sorted(rows, key=lambda x: x["at"], reverse=True):
        out_rows.append(dict(r, name=BY_ID.get(r["cp"], {}).get("name", "?"), test=tmap.get(r["id"])))
    return {"checkpoints": cps, "rows": out_rows, "suggest": suggest, "cutoff_c": CUTOFF_C}

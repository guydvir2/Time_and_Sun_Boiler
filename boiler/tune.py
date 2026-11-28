"""Replay a formula over every saved day (stored_data/YYYY-MM-DD.csv). Read-only: nothing is switched or saved."""
import contextlib
import glob
import io
import os
import re
import threading
from statistics import mean

from .formula import daily_mean, compute_duration
from .weather import load_csv

DAY_FILE = re.compile(r"^(\d{4}-\d{2}-\d{2})\.csv$")
_cache = {"key": None, "days": []}
_lock = threading.Lock()


def sun_hours(lat, lon, day):
    """(sunrise, sunset) as whole local hours, worked out from the place and date (NOAA approximation, no network).
    Local time = this machine's time zone on that date."""
    import math, time as _t
    from datetime import datetime as _dt
    n = day.timetuple().tm_yday
    g = 2 * math.pi / 365 * (n - 1)
    eqt = 229.18 * (0.000075 + 0.001868 * math.cos(g) - 0.032077 * math.sin(g) - 0.014615 * math.cos(2 * g) - 0.040849 * math.sin(2 * g))
    decl = 0.006918 - 0.399912 * math.cos(g) + 0.070257 * math.sin(g) - 0.006758 * math.cos(2 * g) + 0.000907 * math.sin(2 * g) \
        - 0.002697 * math.cos(3 * g) + 0.00148 * math.sin(3 * g)
    la = math.radians(lat)
    x = math.cos(math.radians(90.833)) / (math.cos(la) * math.cos(decl)) - math.tan(la) * math.tan(decl)
    ha = math.degrees(math.acos(max(-1.0, min(1.0, x))))
    noon = _dt(day.year, day.month, day.day, 12)
    off = -(_t.altzone if _t.localtime(_t.mktime(noon.timetuple())).tm_isdst > 0 else _t.timezone) / 60   # minutes east of UTC
    rise = (720 - 4 * (lon + ha) - eqt + off) / 60
    sset = (720 - 4 * (lon - ha) - eqt + off) / 60
    return round(rise) % 24, round(sset) % 24


def saved_days(s):
    """[{date, rows, sunrise, sunset}] for every usable saved day, oldest first. Cached until files change."""
    paths = sorted(p for p in glob.glob(os.path.join(s.stored_dir, "*.csv")) if DAY_FILE.match(os.path.basename(p)))
    key = tuple((p, os.path.getmtime(p)) for p in paths)
    with _lock:
        if key == _cache["key"]:
            return _cache["days"]
        days = []
        for p in paths:
            with contextlib.redirect_stdout(io.StringIO()):
                rows, ok = load_csv(p)
            if ok and len(rows) >= 3:
                hours = [r["time"].hour for r in rows]
                lo, hi = min(hours), max(hours)
                try:                                  # newer files hold the whole day from midnight: use the real sun times
                    sr, ss = sun_hours(float(s.latitude), float(s.longitude), rows[0]["time"].date())
                    lo, hi = max(lo, sr), min(hi, ss) if min(hi, ss) > max(lo, sr) else hi
                except (TypeError, ValueError, AttributeError):
                    pass
                days.append({"date": DAY_FILE.match(os.path.basename(p)).group(1), "rows": rows, "sunrise": lo, "sunset": hi})
        _cache.update(key=key, days=days)
        return days


def replay(s, formula, sunshine=None):
    """What `formula` gives on each saved day: [{date, temp, clouds, minutes, sun_pct?}]."""
    out = []
    for d in saved_days(s):
        t, cc = daily_mean(d["rows"], d["sunrise"], d["sunset"], formula)
        if t is None:
            continue
        row = {"date": d["date"], "temp": round(t, 1), "clouds": round(cc), "minutes": compute_duration(t, cc, formula)}
        if sunshine and d["date"] in sunshine:
            row["sun_pct"] = sunshine[d["date"]]["sun_pct"]
        out.append(row)
    return out


def compare(current, new):
    """Summary of new vs current replays (same days)."""
    if not current:
        return {"days": 0}
    by = {r["date"]: r["minutes"] for r in current}
    diffs = [r["minutes"] - by[r["date"]] for r in new if r["date"] in by]
    return {"days": len(diffs), "avg_current": round(mean(by.values())), "avg_new": round(mean(r["minutes"] for r in new)),
            "changed": sum(1 for x in diffs if x), "more": sum(1 for x in diffs if x > 0),
            "less": sum(1 for x in diffs if x < 0), "max_up": max(diffs + [0]), "max_down": min(diffs + [0])}


def daily(s, formula, now=None, days=14):
    """One row per day, newest first: what the weather was and how long the boiler ran.
    [{date, sunrise, sunset, lo, hi, clouds, auto, added}]. Weather fields are None on days with no saved file;
    sunrise/sunset are whole hours (the saved file covers sunrise..sunset)."""
    from . import runs
    wx = {d["date"]: d for d in saved_days(s)}
    out = []
    for r in reversed(runs.totals(s, now, days=days)["per_day"]):
        row = {"date": r["date"], "auto": r["auto"], "added": r["preset"] + r["manual"],
               "sunrise": None, "sunset": None, "lo": None, "hi": None, "clouds": None}
        d = wx.get(r["date"])
        if d:
            temps = [x["temp"] for x in d["rows"] if d["sunrise"] <= x["time"].hour <= d["sunset"]] or [x["temp"] for x in d["rows"]]
            _, cc = daily_mean(d["rows"], d["sunrise"], d["sunset"], formula)
            row.update(sunrise=d["sunrise"], sunset=d["sunset"], lo=round(min(temps)), hi=round(max(temps)),
                       clouds=None if cc is None else round(cc))
        out.append(row)
    return out

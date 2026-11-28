"""Update check: pure summary logic (no network)."""
from boiler import updates

B = [{"name": "master", "sha": "a" * 40, "date": "2026-10-01T10:00:00Z", "message": "old"},
     {"name": "feature/open-controls", "sha": "b" * 40, "date": "2026-11-11T16:00:00Z", "message": "new"},
     {"name": "fix/x", "sha": "c" * 40, "date": "2026-11-05T10:00:00Z", "message": "mid"}]


def test_up_to_date_on_newest():
    r = updates.summarize(B, {"branch": "feature/open-controls", "commit": "bbbbbbb"})
    assert r["level"] == "green" and r["suggested"] == "feature/open-controls"
    assert [x["name"] for x in r["branches"]][0] == "feature/open-controls"      # newest first


def test_update_available_on_same_branch():
    r = updates.summarize(B, {"branch": "feature/open-controls", "commit": "1234567"})
    assert r["level"] == "yellow" and "Update available" in r["text"]


def test_other_branch_is_newer():
    r = updates.summarize(B, {"branch": "fix/x", "commit": "ccccccc"})
    assert r["level"] == "yellow" and "newer branch" in r["text"]


def test_unknown_running_version_and_command_is_quoted():
    r = updates.summarize(B + [{"name": "a b;rm", "sha": "d" * 40, "date": "", "message": ""}], {"branch": "", "commit": ""})
    assert r["level"] == "yellow" and "unknown" in r["text"].lower()
    assert [x["command"] for x in r["branches"] if x["name"] == "a b;rm"][0].endswith("./deploy.sh 'a b;rm'")


def test_same_flag_and_no_update_when_on_latest(monkeypatch):
    run = {"branch": "feature/open-controls", "commit": "bbbbbbb"}
    rows = {x["name"]: x for x in updates.summarize(B, run)["branches"]}
    assert rows["feature/open-controls"]["same"] and not rows["master"]["same"]
    monkeypatch.setenv("UPDATER_TOKEN", "t")
    monkeypatch.setattr(updates, "running", lambda: run)
    monkeypatch.setitem(updates._cache, "branches", B)
    monkeypatch.setitem(updates._cache, "at", __import__("time").time())
    called = []
    monkeypatch.setattr(updates, "_updater", lambda *a, **k: called.append(a))
    ok, msg = updates.start_update("feature/open-controls")
    assert not ok and "Nothing to update" in msg and not called            # the updater is never asked


def test_rate_limit_keeps_last_list(monkeypatch):
    import time as _t
    updates._cache.update(at=_t.time() - 9999, branches=list(B))
    def boom(path):
        raise updates.RateLimited("19:45")
    monkeypatch.setattr(updates, "_get", boom)
    r = updates.check(refresh=True)
    assert r["ok"] and "limit" in r["text"] and "19:45" in r["text"]
    updates._cache.update(at=0.0, branches=None)
    r = updates.check(refresh=True)
    assert not r["ok"] and "19:45" in r["message"]


def test_commits_are_remembered(monkeypatch):
    calls = []
    def fake(path):
        calls.append(path)
        if path.startswith("branches"):
            return [{"name": "v2", "commit": {"sha": "f" * 40}}]
        return {"commit": {"committer": {"date": "2026-11-28T10:00:00Z"}, "message": "x"}}
    monkeypatch.setattr(updates, "_get", fake)
    updates._commits.clear()
    updates.fetch_branches(); updates.fetch_branches()
    assert sum(1 for c in calls if c.startswith("commits/")) == 1


def test_sun_hours_israel():
    import os, time
    from datetime import date
    from boiler.tune import sun_hours
    os.environ["TZ"] = "Asia/Jerusalem"; time.tzset()
    assert sun_hours(32.0, 34.8, date(2026, 11, 28)) == (6, 17)   # 06:20 / 16:33
    assert sun_hours(32.0, 34.8, date(2026, 6, 21)) == (6, 20)    # 05:33 / 19:47 (summer time)

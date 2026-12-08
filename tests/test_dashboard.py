"""Dashboard tests: pure logic + Streamlit AppTest of every page in REPLAY mode and degraded LIVE mode.
No cluster and no MongoDB are needed."""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dashboard"))
import logic as L  # noqa: E402

T = datetime(2026, 12, 8, 12, tzinfo=timezone.utc)


def latest(vals):
    rows = [{"source": "x", "entity": e, "metric": m, "unit": "", "value": v, "ts": T} for (e, m), v in vals.items()]
    return pd.DataFrame(rows)


def test_freshness_and_missing_values():
    assert L.freshness(None, T) == ("no data", None)
    assert L.freshness(T - timedelta(seconds=5), T)[0] == "fresh"
    assert L.freshness(T - timedelta(seconds=60), T)[0] == "stale"
    assert L.freshness(T - timedelta(seconds=600), T)[0] == "no data"
    assert L.value(pd.DataFrame(), "a", "b") is None                       # missing is None, never 0
    assert L.fmt_value(None) == "n/a"


def test_status_logic():
    ok = latest({("namenode", "live_datanodes"): 2, ("spark-master", "alive_workers"): 2,
                   ("cg-workload-consumer/cg.workload.events", "lag"): 12, ("resourcemanager", "active_nodes"): 1})
    s = L.subsystem_status(ok)
    assert L.global_status(s, [], "fresh", [])[0] == "healthy"
    bad = latest({("namenode", "live_datanodes"): 1, ("cg-datanode2", "up"): 0})
    s = L.subsystem_status(bad)
    assert s["hdfs"]["state"] == "critical" and s["spark"]["state"] == "unknown"
    assert L.container_state(bad, "cg-datanode2") == "down" and L.container_state(bad, "cg-kafka") == "unknown"
    assert L.global_status(s, [{"severity": "critical"}], "fresh", ["cg-datanode2"])[0] == "critical"
    assert L.global_status(L.subsystem_status(ok), [], "stale", [])[0] == "warning"
    assert L.global_status(L.subsystem_status(ok), [], "no data", [])[0] == "unknown"


def test_incident_view_at_time():
    inc = {"start": T, "detected_at": T + timedelta(seconds=5), "resolved_at": T + timedelta(seconds=100), "status": "resolved"}
    assert L.incident_view(inc, T) is None
    v = L.incident_view(inc, T + timedelta(seconds=50))
    assert v["status"] == "open" and v["resolved_at"] is None and v["duration_s"] == 50
    assert L.incident_view(inc, T + timedelta(seconds=200))["status"] == "resolved"


def test_sanitize_and_wording():
    fake = "mongodb" + "://user:" + "s3cr" + "et@host:27017/db"           # built at runtime: no literal URI in the repo
    assert "s3cret" not in L.sanitize("failed " + fake)
    assert "not a probability" in L.SCORE_NOTE and "not a proven cause" in L.ASSOCIATION_NOTE
    src = (ROOT / "dashboard" / "app.py").read_text(encoding="utf-8").lower()
    assert "probability" not in src.replace("not a probability", "")


def test_with_gaps_inserts_nan():
    ws = pd.to_datetime(["2026-12-08T12:00:00Z", "2026-12-08T12:00:10Z", "2026-12-08T12:01:00Z"])
    df = pd.DataFrame({"window_start": ws, "series": "a", "v": [1.0, 2.0, 3.0]})
    g = L.with_gaps(df)
    assert len(g) == 4 and g["v"].isna().sum() == 1


def test_replay_source_never_shows_future():
    from sources import ReplaySource
    r = ReplaySource("test-01")
    assert len(r.window_starts) == 265
    r.cursor = r.start + timedelta(minutes=10)
    lat = r.latest()
    assert (lat["ts"] <= r.cursor).all()
    assert all(i["detected_at"] <= r.cursor for i in r.incidents())
    det = r.detections(r.start, r.end)
    assert (det["window_start"] <= r.cursor).all()
    r.cursor = r.end
    assert len(r.injections()) == 6 and len(r.incidents()) >= 6


@pytest.fixture
def app(monkeypatch):
    from streamlit.testing.v1 import AppTest
    monkeypatch.delenv("CG_MONGO_URI", raising=False)
    return AppTest.from_file(str(ROOT / "dashboard" / "app.py"), default_timeout=60)


@pytest.mark.parametrize("page", ["overview", "infra", "ai", "incidents", "eval"])
def test_every_page_renders_in_replay(app, monkeypatch, page):
    monkeypatch.setenv("CG_DASH_MODE", "replay")
    app.run()
    app.sidebar.radio[1].set_value(page).run()
    assert not app.exception, app.exception
    text = " ".join(m.value for m in app.markdown)
    assert "REPLAY" in text and "historical" in text


def test_live_without_mongo_degrades_cleanly(app, monkeypatch):
    monkeypatch.setenv("CG_DASH_MODE", "live")
    app.run()
    assert not app.exception
    assert any("unavailable" in m.value for m in app.markdown)
    app.sidebar.radio[1].set_value("eval").run()       # evaluation works without the cluster
    assert not app.exception
    assert any("9.4" in m.value for m in app.markdown)

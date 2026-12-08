"""ClusterGuard AI dashboard (Streamlit + Plotly).

Modes: LIVE (MongoDB, read-only user) and REPLAY (recorded test-01 artifacts, clearly labelled historical).
Run:   streamlit run dashboard/app.py      (env: CG_MONGO_URI, CG_MONGO_DB, CG_DASH_MODE=live|replay)
"""
from __future__ import annotations

import os
import sys
import time
from datetime import timedelta
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
import logic as L  # noqa: E402
from sources import SUBSYSTEMS, LiveSource, ReplaySource, load_json, load_manifest  # noqa: E402

st.set_page_config(page_title="ClusterGuard AI", page_icon="🛡️", layout="wide", initial_sidebar_state="expanded")

ACCENT, OK, WARN, CRIT, MUTED = "#2DD4BF", "#22C55E", "#F59E0B", "#EF4444", "#94A3B8"
STATE_COLOR = {"ok": OK, "up": OK, "healthy": OK, "warning": WARN, "paused": WARN, "stale": WARN, "critical": CRIT,
               "down": CRIT, "unknown": MUTED, "no data": MUTED, "fresh": OK, "open": CRIT, "resolved": OK}
SEV_COLOR = {"critical": CRIT, "warning": WARN, "info": MUTED}
METHOD_LABEL = {"rule": "Rule-based", "ml": "Isolation Forest", "both": "Hybrid (rule + IF)"}
PAGES = {"overview": "Overview", "infra": "Infrastructure", "ai": "AI Detection", "incidents": "Incident Center",
         "eval": "Experimental Evaluation"}

st.markdown(f"""
<style>
  .block-container {{padding-top: 3.2rem; padding-bottom: 2rem;}}
  [data-testid="stSidebar"] {{background: #0A1020; border-right: 1px solid #1E293B;}}
  .cg-card {{background: #0F172A; border: 1px solid #1E293B; border-radius: 10px; padding: 14px 16px; height: 100%;}}
  .cg-card h4 {{margin: 0 0 6px 0; font-size: 0.78rem; letter-spacing: .06em; text-transform: uppercase; color: {MUTED};}}
  .cg-big {{font-size: 1.7rem; font-weight: 650; color: #F1F5F9; line-height: 1.2;}}
  .cg-sub {{font-size: 0.8rem; color: {MUTED};}}
  .cg-dot {{display:inline-block; width:9px; height:9px; border-radius:50%; margin-right:6px; vertical-align: middle;}}
  .cg-row {{font-size: 0.85rem; color: #CBD5E1; margin: 2px 0;}}
  .cg-banner {{border-radius: 8px; padding: 8px 14px; font-weight: 600; margin-bottom: 10px; font-size: .9rem;}}
  .cg-pill {{display:inline-block; border-radius: 999px; padding: 1px 9px; font-size: .74rem; font-weight: 600; margin-right: 4px;}}
  .cg-brand {{font-size: 1.25rem; font-weight: 700; color: #F1F5F9;}}
  .cg-brand span {{color: {ACCENT};}}
</style>""", unsafe_allow_html=True)

LOGO = f"""<svg width="30" height="30" viewBox="0 0 32 32" style="vertical-align:middle;margin-right:8px">
<path d="M16 2 L28 7 V15 C28 23 22.5 28.5 16 30 C9.5 28.5 4 23 4 15 V7 Z" fill="none" stroke="{ACCENT}" stroke-width="2.2"/>
<circle cx="11" cy="14" r="2" fill="{ACCENT}"/><circle cx="21" cy="14" r="2" fill="{ACCENT}"/><circle cx="16" cy="21" r="2" fill="{ACCENT}"/>
<path d="M11 14 L16 21 L21 14 Z" fill="none" stroke="{ACCENT}" stroke-width="1.2"/></svg>"""


def dot(state: str) -> str:
    return f'<span class="cg-dot" style="background:{STATE_COLOR.get(state, MUTED)}"></span>'


def pill(text: str, color: str) -> str:
    return f'<span class="cg-pill" style="background:{color}22;color:{color};border:1px solid {color}55">{text}</span>'


def card(title: str, big: str, sub: str = "", state: str | None = None):
    st.markdown(f'<div class="cg-card"><h4>{title}</h4><div class="cg-big">{dot(state) if state else ""}{big}</div>'
                f'<div class="cg-sub">{sub}</div></div>', unsafe_allow_html=True)


def fig_layout(fig: go.Figure, title: str = "", height: int = 300, yunit: str = "") -> go.Figure:
    fig.update_layout(template="plotly_dark", height=height, margin=dict(l=10, r=10, t=36 if title else 10, b=10),
                      title=dict(text=title, font=dict(size=13)), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="#0F172A",
                      legend=dict(orientation="h", y=-0.22, font=dict(size=10)), hovermode="x unified",
                      yaxis_title=yunit, font=dict(size=11))
    fig.update_xaxes(gridcolor="#1E293B")
    fig.update_yaxes(gridcolor="#1E293B")
    return fig


# --------------------------------------------------------------------------- source and mode
qp = st.query_params
default_mode = qp.get("mode", os.environ.get("CG_DASH_MODE", "live")).lower()


@st.cache_resource(show_spinner=False)
def live_source():
    uri = os.environ.get("CG_MONGO_URI", "")
    if not uri:
        return None
    return LiveSource(uri, os.environ.get("CG_MONGO_DB", "clusterguard"))


@st.cache_resource(show_spinner=False)
def replay_source():
    return ReplaySource("test-01")


with st.sidebar:
    st.markdown(f'<div class="cg-brand">{LOGO}ClusterGuard <span>AI</span></div>', unsafe_allow_html=True)
    st.caption("Intelligent Big Data cluster monitoring")
    mode = st.radio("Data mode", ["LIVE", "REPLAY"], index=1 if default_mode == "replay" else 0, horizontal=True,
                    help="LIVE = current telemetry from MongoDB. REPLAY = recorded experiment test-01 (historical).")
    page_keys = list(PAGES)
    page = st.radio("Section", page_keys, format_func=PAGES.get,
                    index=page_keys.index(qp.get("page", "overview")) if qp.get("page", "overview") in page_keys else 0)
    st.query_params.update({"mode": mode.lower(), "page": page})

src = None
error = None
if mode == "LIVE":
    try:
        src = live_source()
        if src is None:
            error = "CG_MONGO_URI is not set: live data unavailable. Use REPLAY mode."
        else:
            src.ping()
    except Exception as exc:   # never show the connection string
        error = "MongoDB unavailable: " + L.sanitize(type(exc).__name__)
else:
    src = replay_source()

with st.sidebar:
    if mode == "REPLAY":
        rs: ReplaySource = src
        ws = rs.window_starts
        if "replay_idx" not in st.session_state:
            st.session_state.replay_idx = len(ws) - 1
        if "replay_set" in st.session_state:          # requested by a button / the player (before the widget exists)
            st.session_state.replay_idx = st.session_state.pop("replay_set")
        st.markdown("**Replay clock** (historical)")
        idx = st.slider("position", 0, len(ws) - 1, key="replay_idx", label_visibility="collapsed",
                        format="%d")
        rs.cursor = pd.Timestamp(ws[idx]).to_pydatetime() + timedelta(seconds=30)
        st.caption(f"{rs.cursor:%Y-%m-%d %H:%M:%S} UTC · window {idx + 1}/{len(ws)}")
        c1, c2 = st.columns(2)
        playing = c1.toggle("Play", key="replay_play", help="Advances 30 s of recorded time every 2 s")
        if c2.button("Start"):
            st.session_state.replay_set = 0
            st.rerun()
        inj_names = {f"{i['scenario']} {i['t_inject']:%H:%M:%S}": i for i in sorted(rs._injections, key=lambda d: d["t_inject"])}
        jump = st.selectbox("Jump to injection", ["–"] + list(inj_names))
        if jump != "–" and st.session_state.get("last_jump") != jump:
            st.session_state.last_jump = jump
            t = inj_names[jump]["t_inject"] - timedelta(seconds=60)
            st.session_state.replay_set = max(0, sum(1 for w in ws if pd.Timestamp(w).to_pydatetime() <= t) - 1)
            st.rerun()
    else:
        playing = False
        auto = st.toggle("Auto-refresh (10 s)", value=True, key="auto_refresh")
    st.divider()
    man = load_manifest()
    st.caption(f"Model **{man.get('model_version', '?')}** (frozen {str(man.get('frozen_at', ''))[:16]}Z) · "
               f"rules {(man.get('rules') or {}).get('version', '?')}")

if mode == "REPLAY":
    st.markdown(f'<div class="cg-banner" style="background:{WARN}22;border:1px solid {WARN};color:{WARN}">'
                f'⏪ REPLAY — historical recording <b>test-01</b> ({rs.start:%Y-%m-%d %H:%M}–{rs.end:%H:%M} UTC). '
                f'This is not live telemetry. Replay clock: {rs.cursor:%H:%M:%S} UTC.</div>', unsafe_allow_html=True)
elif not error:
    try:
        _last = src.last_raw_ts()
    except Exception:
        _last = None
    _fresh, _age = L.freshness(_last, src.clock())
    if _fresh == "fresh":
        st.markdown(f'<div class="cg-banner" style="background:{OK}18;border:1px solid {OK}66;color:{OK}">'
                    f'● LIVE — current telemetry from MongoDB (read-only) · last measurement {max(0, _age):.0f} s ago · '
                    f'refreshed every 10 s when auto-refresh is on</div>', unsafe_allow_html=True)
    else:
        st.markdown(f'<div class="cg-banner" style="background:{WARN}22;border:1px solid {WARN};color:{WARN}">'
                    f'● LIVE — telemetry {"stale" if _fresh == "stale" else "missing"}: '
                    f'{"no measurement received" if _age is None else "last measurement %.0f s ago" % _age} '
                    f'(collector or pipeline stopped?). Values below may be n/a.</div>', unsafe_allow_html=True)
else:
    st.markdown(f'<div class="cg-banner" style="background:{CRIT}22;border:1px solid {CRIT};color:{CRIT}">'
                f'● LIVE — {error}</div>', unsafe_allow_html=True)
    if page != "eval":
        st.info("Live telemetry is unavailable. The Experimental Evaluation section and REPLAY mode work without the cluster.")
        st.stop()


# --------------------------------------------------------------------------- cached queries (bounded)
def _key():
    return (mode, src.cursor.isoformat() if mode == "REPLAY" else int(time.time() // 5))


@st.cache_data(ttl=5, max_entries=32, show_spinner=False)
def q_latest(_k):
    return src.latest()


@st.cache_data(ttl=10, max_entries=64, show_spinner=False)
def q_series(_k, pairs: tuple, minutes: int):
    a, b = L.range_bounds(src.clock(), minutes)
    df = src.series(list(pairs), a, b)
    if not df.empty:
        df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
        df["series"] = df["entity"] + " · " + df["metric"]
    return df


@st.cache_data(ttl=10, max_entries=32, show_spinner=False)
def q_detections(_k, minutes: int):
    a, b = L.range_bounds(src.clock(), minutes)
    df = src.detections(a, b)
    if not df.empty:
        df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
    return df


@st.cache_data(ttl=5, max_entries=16, show_spinner=False)
def q_incidents(_k):
    return src.incidents()


@st.cache_data(ttl=10, max_entries=16, show_spinner=False)
def q_injections(_k):
    return src.injections()


def line_chart(df: pd.DataFrame, title: str, unit: str, stat: str = "avg", height: int = 280, hline=None, step=False):
    if df is None or df.empty:
        st.markdown(f'<div class="cg-card"><h4>{title}</h4><div class="cg-sub">No measurement in the selected range '
                    f'(service unavailable, metric not reported, or window not yet complete).</div></div>', unsafe_allow_html=True)
        return
    d = L.with_gaps(df[["window_start", "series", stat]].rename(columns={stat: "v"}))
    fig = go.Figure()
    for name, g in d.groupby("series"):
        fig.add_trace(go.Scatter(x=g["window_start"], y=g["v"], name=name, mode="lines", connectgaps=False,
                                 line=dict(width=1.8, shape="hv" if step else "linear")))
    if hline is not None:
        fig.add_hline(y=hline, line_dash="dot", line_color=MUTED)
    shade_injections(fig)
    st.plotly_chart(fig_layout(fig, title, height, unit), width="stretch", config={"displayModeBar": False})


VIEW = {"minutes": 30}


def shade_injections(fig):
    """Shade ground-truth injections that overlap the visible range, and pin the x-axis to that range."""
    colors = {"datanode": CRIT, "cpu": WARN, "kafka-lag": "#A78BFA"}
    a, b = L.range_bounds(src.clock(), VIEW["minutes"])
    fig.update_xaxes(range=[a, b])
    for inj in q_injections(_key()):
        end = inj.get("t_restore") or src.clock()
        if end < a or inj["t_inject"] > b:
            continue
        fig.add_vrect(x0=inj["t_inject"], x1=end, fillcolor=colors.get(inj["scenario"], MUTED), opacity=0.12,
                      line_width=0, annotation_text=inj["scenario"], annotation_position="top left",
                      annotation_font_size=9, annotation_font_color=MUTED)


def minutes_selector(default=30, key="range"):
    if mode == "REPLAY":
        v = st.select_slider("Time range (minutes before replay clock)", [15, 30, 45], value=45, key=key)
    else:
        v = st.select_slider("Time range (minutes)", [15, 30, 60, 180], value=default, key=key)
    VIEW["minutes"] = v
    return v


def open_incidents():
    return [i for i in q_incidents(_key()) if i.get("status") == "open"]


# --------------------------------------------------------------------------- pages
def page_overview():
    VIEW["minutes"] = 45 if mode == "REPLAY" else 30
    latest = q_latest(_key())
    now = src.clock()
    last_ts = latest["ts"].max() if not latest.empty else None
    fresh, age = L.freshness(last_ts.to_pydatetime() if hasattr(last_ts, "to_pydatetime") else last_ts, now)
    if mode == "REPLAY":
        fresh, age = ("fresh", 0.0) if not latest.empty else ("no data", None)
    age = None if age is None else max(0.0, age)
    subs = L.subsystem_status(latest)
    containers = {n: L.container_state(latest, n) for g in L.GROUPS.values() for n in g}
    down = [n for n, s in containers.items() if s == "down"]
    incs = open_incidents()
    gstate, reason = L.global_status(subs, incs, fresh, down)
    label = {"healthy": "Healthy", "warning": "Degraded", "critical": "Incident", "unknown": "Unknown"}[gstate]

    c = st.columns([1.3, 1, 1, 1, 1])
    with c[0]:
        card("Cluster status", label, reason, gstate)
    with c[1]:
        h = subs["hdfs"]
        card("HDFS live DataNodes", "n/a" if h["value"] is None else f"{h['value']:.0f} / {h['expected']}", "NameNode view", h["state"])
    with c[2]:
        s = subs["spark"]
        card("Spark workers alive", "n/a" if s["value"] is None else f"{s['value']:.0f} / {s['expected']}", "standalone master", s["state"])
    with c[3]:
        k = subs["kafka"]
        card("Kafka consumer lag", "n/a" if k["value"] is None else f"{k['value']:,.0f}", "cg-workload-consumer (messages)", k["state"])
    with c[4]:
        sev = {"critical": sum(i["severity"] == "critical" for i in incs), "warning": sum(i["severity"] == "warning" for i in incs)}
        card("Active incidents", str(len(incs)), f"{sev['critical']} critical · {sev['warning']} warning",
             "critical" if sev["critical"] else "warning" if incs else "ok")

    tag = "data time" if mode == "REPLAY" else ("updated" if age is not None else "")
    st.caption(f"{dot(fresh)} Telemetry {fresh} · last measurement {('%.0f s ago' % age) if (age is not None and mode == 'LIVE') else (last_ts.strftime('%H:%M:%S UTC') if last_ts is not None else 'none')} "
               f"· {len(latest)} series · {tag} {now:%H:%M:%S} UTC · "
               f"{sum(v != 'unknown' for v in containers.values())} monitored containers", unsafe_allow_html=True)

    st.markdown("#### Topology")
    cols = st.columns(len(L.GROUPS))
    for col, (group, names) in zip(cols, L.GROUPS.items()):
        rows = []
        for n in names:
            s = containers[n]
            cpu = L.value(latest, n, "cpu_pct")
            mem = L.value(latest, n, "mem_mb")
            extra = "" if s in ("down", "unknown") else f'<span style="color:{MUTED}"> {L.fmt_value(cpu, "%")} · {L.fmt_value(mem, "MB")}</span>'
            rows.append(f'<div class="cg-row">{dot(s)}{n.replace("cg-", "")}{extra}</div>')
        gs = "critical" if any(containers[n] == "down" for n in names) else ("unknown" if all(containers[n] == "unknown" for n in names) else "ok")
        col.markdown(f'<div class="cg-card"><h4>{dot(gs)}{group}</h4>{"".join(rows)}</div>', unsafe_allow_html=True)
    st.caption("CPU in % of one core (as `docker stats`), memory excluding page cache. n/a = not measured in the last cycle.")

    a, b = st.columns(2)
    with a:
        df = q_series(_key(), tuple((w, "cpu_limit_pct") for w in ("cg-spark-worker-1", "cg-spark-worker-2")), VIEW["minutes"])
        line_chart(df, "Spark worker CPU (% of 2-CPU limit, 30 s window avg)", "%", hline=85)
    with b:
        df = q_series(_key(), (("cg-workload-consumer/cg.workload.events", "lag"),), VIEW["minutes"])
        line_chart(df, "Kafka consumer lag (window max)", "messages", stat="max", hline=1000)
    a, b = st.columns(2)
    with a:
        df = q_series(_key(), (("namenode", "live_datanodes"), ("namenode", "under_replicated_blocks")), VIEW["minutes"])
        line_chart(df, "HDFS: live DataNodes and under-replicated blocks (window min / max)", "count", stat="min", step=True)
    with b:
        names = [n for g in ("HDFS", "Spark", "Kafka") for n in L.GROUPS[g]]
        rows = [{"container": n, "state": containers[n], "CPU %": L.value(latest, n, "cpu_pct"), "mem MB": L.value(latest, n, "mem_mb"),
                 "mem % of limit": L.value(latest, n, "mem_pct")} for n in names]
        st.markdown("**Resource summary (latest cycle)**")
        st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch", height=300,
                     column_config={"CPU %": st.column_config.NumberColumn(format="%.1f"), "mem MB": st.column_config.NumberColumn(format="%.0f"),
                                    "mem % of limit": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.0f%%")})


def page_infra():
    m = minutes_selector()
    tabs = st.tabs(["HDFS & YARN", "Spark", "Kafka", "Containers"])
    with tabs[0]:
        a, b = st.columns(2)
        with a:
            line_chart(q_series(_key(), (("namenode", "live_datanodes"), ("namenode", "dead_datanodes"), ("namenode", "stale_datanodes")), m),
                       "DataNodes (live / dead / stale)", "count", stat="min", step=True)
            line_chart(q_series(_key(), (("datanode1", "nn_last_contact_s"), ("datanode2", "nn_last_contact_s")), m),
                       "Seconds since last DataNode heartbeat (NameNode view, max)", "s", stat="max")
        with b:
            line_chart(q_series(_key(), (("namenode", "under_replicated_blocks"), ("namenode", "missing_blocks")), m),
                       "Block redundancy (max)", "blocks", stat="max", step=True)
            line_chart(q_series(_key(), (("datanode1", "write_kbps"), ("datanode2", "write_kbps")), m),
                       "DataNode write throughput", "kB/s")
        a, b = st.columns(2)
        with a:
            line_chart(q_series(_key(), (("resourcemanager", "active_nodes"), ("resourcemanager", "lost_nodes"), ("resourcemanager", "apps_running")), m),
                       "YARN nodes and running applications", "count", stat="max", step=True)
        with b:
            line_chart(q_series(_key(), (("resourcemanager", "allocated_mb"), ("resourcemanager", "available_mb")), m),
                       "YARN memory", "MB")
    with tabs[1]:
        a, b = st.columns(2)
        with a:
            line_chart(q_series(_key(), (("spark-master", "alive_workers"), ("spark-master", "cores_used"), ("spark-master", "active_apps")), m),
                       "Spark master: alive workers, used cores, applications", "count", stat="min", step=True)
            line_chart(q_series(_key(), (("spark-worker-1", "heartbeat_age_s"), ("spark-worker-2", "heartbeat_age_s")), m),
                       "Worker heartbeat age (master view)", "s", stat="max")
        with b:
            line_chart(q_series(_key(), (("cg-spark-worker-1", "cpu_limit_pct"), ("cg-spark-worker-2", "cpu_limit_pct")), m),
                       "Worker CPU (% of limit)", "%", hline=85)
            line_chart(q_series(_key(), (("cg-spark-worker-1", "mem_pct"), ("cg-spark-worker-2", "mem_pct")), m),
                       "Worker memory (% of container limit)", "%")
    with tabs[2]:
        e = "cg-workload-consumer/cg.workload.events"
        a, b = st.columns(2)
        with a:
            line_chart(q_series(_key(), ((e, "lag"),), m), "Workload consumer lag (max)", "messages", stat="max", hline=1000)
        with b:
            line_chart(q_series(_key(), ((e, "produce_rate"), (e, "consume_rate")), m), "Production vs consumption rate", "msg/s")
        line_chart(q_series(_key(), (("cg-mongo-writer/cg.metrics.raw", "lag"), ("cg-mongo-writer/cg.features", "lag")), m),
                   "Monitoring pipeline lag (writer group, self-monitoring)", "messages", stat="max", height=240)
    with tabs[3]:
        names = [n for g in L.GROUPS.values() for n in g]
        sel = st.multiselect("Containers", names, default=["cg-namenode", "cg-datanode1", "cg-datanode2", "cg-spark-worker-1",
                                                           "cg-spark-worker-2", "cg-kafka"])
        metric = st.selectbox("Metric", ["cpu_pct", "cpu_limit_pct", "mem_mb", "mem_pct", "net_rx_kbps", "net_tx_kbps", "up"],
                              format_func={"cpu_pct": "CPU (% of one core)", "cpu_limit_pct": "CPU (% of container limit)",
                                           "mem_mb": "Memory (MB)", "mem_pct": "Memory (% of limit)", "net_rx_kbps": "Network in (kB/s)",
                                           "net_tx_kbps": "Network out (kB/s)", "up": "Running (1/0)"}.get)
        unit = {"cpu_pct": "%", "cpu_limit_pct": "%", "mem_mb": "MB", "mem_pct": "%", "net_rx_kbps": "kB/s", "net_tx_kbps": "kB/s", "up": ""}[metric]
        line_chart(q_series(_key(), tuple((n, metric) for n in sel), m), f"Containers · {metric}", unit,
                   stat="min" if metric == "up" else "avg", height=360, step=metric == "up")
        st.caption("Block I/O counters are not reported by this Docker engine since the Phase 2 restart (cgroup data "
                   "unavailable); they are shown as missing rather than as zero.")


def page_ai():
    man = load_manifest()
    th = man.get("thresholds") or {}
    c = st.columns(4)
    with c[0]:
        card("Model", man.get("model_version", "?"), f"frozen {str(man.get('frozen_at', ''))[:16]}Z · calib {man.get('calibration_run')}", "ok")
    for col, s in zip(c[1:], SUBSYSTEMS):
        with col:
            card(f"{s} threshold", f"{th.get(s, float('nan')):.4f}", f"{len((man.get('features') or {}).get(s, []))} features · FPR target ≤ 1 % on calibration")
    st.caption(L.SCORE_NOTE)
    m = minutes_selector(key="ai_range")
    det = q_detections(_key(), m)
    if det.empty:
        st.info("No scored windows in the selected range (the detector writes one document per 30 s window, ~30–60 s after the window).")
        return
    for s in SUBSYSTEMS:
        d = det[det["subsystem"] == s].sort_values("window_start")
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=d["window_start"], y=d["score"], mode="lines", name="IF score", line=dict(color=ACCENT, width=1.8)))
        an = d[d["anomaly"] == True]  # noqa: E712
        fig.add_trace(go.Scatter(x=an["window_start"], y=an["score"], mode="markers", name="score > threshold",
                                 marker=dict(color=WARN, size=6)))
        al = d[d["ml_alert"] == True]  # noqa: E712
        fig.add_trace(go.Scatter(x=al["window_start"], y=al["score"], mode="markers", name="IF alert (2 consecutive)",
                                 marker=dict(color=CRIT, size=9, symbol="diamond-open", line=dict(width=2))))
        if s in th:
            fig.add_hline(y=th[s], line_dash="dash", line_color="#E2E8F0", annotation_text=f"threshold {th[s]:.3f}",
                          annotation_font_size=10)
        shade_injections(fig)
        st.plotly_chart(fig_layout(fig, f"{s} — Isolation Forest score", 230, "score"), width="stretch", config={"displayModeBar": False})
    # rule hits
    r = det[det["subsystem"] == "compute"][["window_start", "rules"]].explode("rules").dropna()
    if not r.empty:
        fig = go.Figure(go.Scatter(x=r["window_start"], y=r["rules"], mode="markers", marker=dict(color=CRIT, size=8, symbol="square"),
                                   name="rule hit"))
        st.plotly_chart(fig_layout(fig, "Rule-based baseline: rule hits per window (R1–R7)", 180), width="stretch", config={"displayModeBar": False})
    else:
        st.caption("No window rule (R1–R7) fired in the selected range.")
    st.markdown("#### Latest scored window")
    last = det[det["window_start"] == det["window_start"].max()]
    rows = []
    for _, x in last.iterrows():
        rows.append({"subsystem": x["subsystem"], "score": x["score"], "threshold": x["threshold"],
                     "above threshold": None if x["anomaly"] is None else ("yes" if x["anomaly"] else "no"),
                     "consecutive": x["streak"], "IF alert": "yes" if x["ml_alert"] else "no",
                     "most deviating features (z)": ", ".join(f"{t['feature'].split('/', 1)[1]} ({t['z']:+.1f})" for t in (x["top"] or [])) or "–",
                     "imputed (missing)": ", ".join(x["missing"]) or "–"})
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch",
                 column_config={"score": st.column_config.NumberColumn(format="%.3f"), "threshold": st.column_config.NumberColumn(format="%.3f")})
    st.caption(f"Window {last['window_start'].iloc[0]:%H:%M:%S} UTC. {L.ASSOCIATION_NOTE}"
               + (" Feature deviations are not part of the replay export." if mode == "REPLAY" else ""))
    with st.expander("Detection methods and model configuration"):
        st.markdown(f"""
- **Rule-based** — R1–R7 on 30 s windows (rules {(man.get('rules') or {}).get('version')}) plus fast availability rules on raw events
  (container down, DataNode not live, Spark worker lost, endpoint unreachable), evaluated every 5 s without waiting for the window.
- **Isolation Forest** — one model per subsystem, trained on 264 normal windows of `train-01`; a window is anomalous when its score
  exceeds the frozen threshold; an **IF alert** needs 2 consecutive anomalous windows.
- **Hybrid** — an incident reports `rule`, `ml` or `both` depending on which signals contributed.
- Hyperparameters: `{man.get('hyperparameters')}` · artifact sha256 `{str(man.get('artifact_sha256'))[:16]}…`""")
        st.json(man.get("features") or {}, expanded=False)


def page_incidents():
    incs = q_incidents(_key())
    now = src.clock()
    c = st.columns([1, 1, 1, 2])
    subs = c[0].multiselect("Subsystem", sorted({i["subsystem"] for i in incs}) or SUBSYSTEMS)
    sevs = c[1].multiselect("Severity", ["critical", "warning"])
    stat = c[2].multiselect("Status", ["open", "resolved"])
    sel = [i for i in incs if (not subs or i["subsystem"] in subs) and (not sevs or i["severity"] in sevs) and (not stat or i["status"] in stat)]
    n_open = sum(i["status"] == "open" for i in incs)
    c[3].markdown(f'<div class="cg-card"><h4>Incidents</h4><div class="cg-big">{n_open} open · {len(incs) - n_open} resolved</div>'
                  f'<div class="cg-sub">{len(sel)} shown · newest first</div></div>', unsafe_allow_html=True)
    if not sel:
        st.info("No incident matches the filters.")
    for i in sel[:40]:
        end = i.get("resolved_at") or now
        dur = (end - i["start"]).total_seconds() if i.get("start") else None
        head = (f"{'🔴' if i['status'] == 'open' else '🟢'} {i['subsystem'].upper()} · {i.get('probable_cause', '')[:90]} · "
                f"{i['start']:%H:%M:%S} · {L.fmt_duration(dur)}")
        with st.expander(head, expanded=i["status"] == "open"):
            st.markdown(pill(i["severity"], SEV_COLOR.get(i["severity"], MUTED)) + pill(METHOD_LABEL.get(i.get("method"), i.get("method")), ACCENT)
                        + pill(i["status"], STATE_COLOR[i["status"]]) + " " + " ".join(pill(r, MUTED) for r in i.get("rules", [])),
                        unsafe_allow_html=True)
            a, b = st.columns(2)

            def t(x):
                return "–" if not x else f"{x:%H:%M:%S}"
            a.markdown(f"""
| | |
|---|---|
| Evidence start | {t(i.get('start'))} UTC |
| Alert available | {t(i.get('detected_at'))} UTC |
| First fast rule / window rule / IF | {t(i.get('first_fast_at'))} / {t(i.get('first_rule_at'))} / {t(i.get('first_ml_at'))} |
| Resolved | {t(i.get('resolved_at'))} {"(recovered)" if i['status'] == 'resolved' else "(still open)"} |
| Duration | {L.fmt_duration(dur)} |
| Targets | {', '.join(i.get('targets', [])) or '–'} |""")
            ml = i.get("ml") or {}
            b.markdown(f"**Probable cause (rule-based diagnosis):** {i.get('probable_cause', '–')}")
            b.markdown(f"**Recommendation:** {i.get('recommendation', '–')}")
            if ml.get("max_score") is not None:
                b.markdown(f"**IF max score** {ml['max_score']:.3f} (threshold {ml.get('threshold') or 0:.3f}) — "
                           + ", ".join(f"`{x['feature']}` z={x['z']:+.1f}" for x in ml.get("top_features", [])))
                b.caption(L.ASSOCIATION_NOTE)
            obs = i.get("observed") or {}
            if obs:
                b.markdown("**Observed metrics:** " + ", ".join(f"`{k}`={v}" for k, v in list(obs.items())[:10]))
    st.markdown("#### Injection log (ground truth from the injector, not from the detector)")
    inj = q_injections(_key())
    if inj:
        st.dataframe(pd.DataFrame([{"scenario": x["scenario"], "target": x.get("target"), "run": x.get("run_id"),
                                    "injected": x["t_inject"], "restored": x.get("t_restore"),
                                    "recovered": x.get("t_recovered"), "status": x.get("status")} for x in inj]),
                     hide_index=True, width="stretch")
    else:
        st.caption("No injection recorded.")


def page_eval():
    m = load_json("eval/test-01/metrics.json")
    onset = load_json("eval/test-01/episodes_onset.json")
    dsm = load_json("dataset_manifest.json")
    runs = {r: load_json(f"runs/{r}.summary.json") for r in ("train-01", "calib-03", "test-01")}
    if not m:
        st.error("Evaluation artifacts not found (results/eval/test-01).")
        return
    st.markdown("Frozen results of the independent evaluation run **test-01** (model frozen before the run started). "
                "Figures are read from `results/` — nothing on this page is computed live.")
    c = st.columns(4)
    with c[0]:
        card("Training (train-01)", f"{dsm['selection']['windows_kept']} windows", f"{runs['train-01']['duration_min']} min normal · 3 windows excluded (collector gap)")
    with c[1]:
        card("Calibration (calib-03)", f"{runs['calib-03']['windows']} windows", f"{runs['calib-03']['duration_min']} min normal · thresholds only")
    with c[2]:
        d = m["dataset"]
        card("Test (test-01)", f"{d['windows']} windows", f"{d['normal']} normal · {d['anomalous']} anomalous · {d['transition_excluded']} transition excluded")
    with c[3]:
        card("Injected episodes", str(d["injections"]), "2 × DataNode, 2 × CPU, 2 × Kafka lag · shuffled, seed 2027")
    st.caption("Runs are separated in time: train 15:20–16:05, calibration 23:00–23:20, model frozen 23:24, test 23:26–00:11 UTC (2026-12-07). "
               "Consecutive 30 s windows overlap by 20 s, so windows are correlated observations.")

    st.markdown("#### Window-level comparison")
    names = {"rules": "Rules R1–R7", "ml": "Isolation Forest", "ml_alert(2 consecutive)": "IF alert (2 consecutive)", "combined": "Hybrid (rules OR IF)"}
    rows = [{"detector": names[k], "precision": v["precision"], "recall": v["recall"], "F1": v["f1"], "false-positive rate": v["fpr"],
             "TP": v["tp"], "FP": v["fp"], "FN": v["fn"], "TN": v["tn"]} for k, v in m["window_level"].items()]
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch",
                 column_config={k: st.column_config.NumberColumn(format="%.3f") for k in ("precision", "recall", "F1", "false-positive rate")})
    st.markdown(f'{pill("FPR hybrid 9.4 %", WARN)} {pill("FPR IF compute 8.7 %", WARN)} {pill("FPR rules 0 %", OK)} '
                "The hybrid detector has the best recall and F1 but inherits the Isolation Forest false positives "
                f"({m['window_level']['combined']['fp']} of {m['window_level']['combined']['fp'] + m['window_level']['combined']['tn']} normal windows).",
                unsafe_allow_html=True)
    cols = st.columns(3)
    for col, k in zip(cols, ("rules", "ml", "combined")):
        v = m["window_level"][k]
        z = [[v["tn"], v["fp"]], [v["fn"], v["tp"]]]
        fig = go.Figure(go.Heatmap(z=z, x=["pred normal", "pred anomaly"], y=["normal", "anomalous"], colorscale="Teal", showscale=False,
                                   text=z, texttemplate="%{text}", textfont=dict(size=16)))
        fig.update_yaxes(autorange="reversed")
        col.plotly_chart(fig_layout(fig, f"{names[k]} · P={v['precision']:.2f} R={v['recall']:.2f}", 260), width="stretch", config={"displayModeBar": False})

    a, b = st.columns(2)
    with a:
        rec = pd.DataFrame([{"detector": names[k], "scenario": sc, "recall": r} for k in ("rules", "ml", "combined")
                            for sc, r in m["window_level"][k]["recall_by_scenario"].items()])
        fig = go.Figure()
        for det, g in rec.groupby("detector", sort=False):
            fig.add_trace(go.Bar(x=g["scenario"], y=g["recall"], name=det))
        st.plotly_chart(fig_layout(fig, "Window recall per incident type", 300, "recall"), width="stretch", config={"displayModeBar": False})
    with b:
        if onset:
            ep = pd.DataFrame([{"episode": f"{e['scenario']} {e['t_inject'][11:16]}", "rules": e["rules"]["post_onset_delay_s"],
                                "Isolation Forest": e["ml"]["post_onset_delay_s"], "hybrid": e["combined"]["post_onset_delay_s"]}
                               for e in onset["episodes"]])
            fig = go.Figure()
            for k in ("rules", "Isolation Forest", "hybrid"):
                fig.add_trace(go.Bar(x=ep["episode"], y=ep[k], name=k))
            st.plotly_chart(fig_layout(fig, "Detection delay after injection, post-onset definition (s)", 300, "seconds"),
                            width="stretch", config={"displayModeBar": False})
    if onset:
        st.markdown("#### Episodes: coverage vs genuine post-onset detection")
        tbl = []
        for e in onset["episodes"]:
            row = {"episode": f"{e['scenario']} {e['t_inject'][11:19]}", "duration s": e["duration_s"]}
            for k, lab in (("rules", "rules"), ("ml", "IF"), ("combined", "hybrid")):
                row[f"{lab} coverage s"] = e[k]["coverage_delay_s"]
                row[f"{lab} post-onset s"] = e[k]["post_onset_delay_s"]
            tbl.append(row)
        st.dataframe(pd.DataFrame(tbl), hide_index=True, width="stretch",
                     column_config={c: st.column_config.NumberColumn(format="%.0f") for c in tbl[0] if c.endswith(" s")})
        s = onset["summary"]
        st.caption(f"Coverage = any signal of the expected subsystem during the episode. Post-onset = signal based on data after the injection, "
                   f"from a method that was not already alerting. Episodes detected post-onset: rules {s['rules']['post_onset_detected']}/6, "
                   f"IF {s['ml']['post_onset_detected']}/6, hybrid {s['combined']['post_onset_detected']}/6. "
                   "In the first CPU episode the IF alert was already active ~70 s before the injection (a false alarm), so IF is not credited; "
                   "the hybrid post-onset delay for that episode is the R4 rule at +72 s. Fast availability rules detect DataNode loss in 2–4 s; "
                   "IF needs ~50 s for it.")
    fa = m.get("false_alarm_incidents_per_hour") or {}
    st.markdown("#### Limitations")
    st.markdown(f"""
- One host, one evening, **6 injected episodes**; results describe this testbed, not general performance.
- Normal traffic is a synthetic workload with seeded intensity variation; incidents are controlled and synthetic.
- Calibration used 20 min (118 windows): FPR granularity ≈ 1 %. Test FPR of the compute model (8.7 %) was higher than on calibration (0.8 %).
- False-alarm incidents in 21 min of normal test time: rules 0, IF {len((m.get('false_alarm_incidents_in_normal_time') or {}).get('ml', []))} (≈ {fa.get('ml', 0):.1f}/h — a single event).
- Rule thresholds R2/R6 were adjusted on calibration data (rules v1.1). The 3-seed robustness check was not run.
- Isolation Forest does **not** outperform the rules on DataNode loss; it reacted earlier on CPU overload and Kafka lag in this run.""")


if mode == "LIVE" and error and page == "eval":
    page_eval()
else:
    {"overview": page_overview, "infra": page_infra, "ai": page_ai, "incidents": page_incidents, "eval": page_eval}[page]()


# --------------------------------------------------------------------------- refresh / playback
if mode == "REPLAY" and playing:
    @st.fragment(run_every=2)
    def _player():
        if time.time() - st.session_state.get("_last_tick", 0) >= 1.9:
            st.session_state["_last_tick"] = time.time()
            if st.session_state.replay_idx < len(rs.window_starts) - 1:
                st.session_state.replay_set = min(len(rs.window_starts) - 1, st.session_state.replay_idx + 3)
                st.rerun(scope="app")
    st.session_state["_last_tick"] = time.time()
    _player()
elif mode == "LIVE" and not error and st.session_state.get("auto_refresh", True):
    @st.fragment(run_every=10)
    def _refresher():
        if time.time() - st.session_state.get("_last_full", 0) >= 9.5:
            st.rerun(scope="app")
    st.session_state["_last_full"] = time.time()
    _refresher()

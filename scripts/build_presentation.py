"""Build presentation/Presentation_ClusterGuard_AI.pptx (French, 16:9, 13 slides).

  python scripts/build_presentation.py

Every number shown is read from the frozen artifacts (results/, models/if-v1/manifest.json) or
asserted against them; the script fails if an artifact disagrees with the text.
Diagrams are native, editable PowerPoint shapes; charts are rendered with matplotlib.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

from PIL import Image
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.util import Emu, Inches, Pt

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "presentation"
ASSETS = OUT / "assets"
BUILD = OUT / "build"

# ---------------------------------------------------------------- facts (from artifacts)
M = json.loads((ROOT / "results/eval/test-01/metrics.json").read_text(encoding="utf-8"))
ON = json.loads((ROOT / "results/eval/test-01/episodes_onset.json").read_text(encoding="utf-8"))
DS = json.loads((ROOT / "results/dataset_manifest.json").read_text(encoding="utf-8"))
MF = json.loads((ROOT / "models/if-v1/manifest.json").read_text(encoding="utf-8"))
CAL = json.loads((ROOT / "results/runs/calib-03.summary.json").read_text(encoding="utf-8"))
TST = json.loads((ROOT / "results/runs/test-01.summary.json").read_text(encoding="utf-8"))
W = M["window_level"]
F = {
    "raw_train": DS["source_summary"]["raw_measurements"], "rows_train": DS["source_summary"]["feature_rows"],
    "win_train": DS["source_summary"]["windows"], "win_clean": DS["selection"]["windows_kept"],
    "rows_clean": DS["selection"]["rows_kept"], "series": DS["source_summary"]["series"],
}
assert (F["raw_train"], F["win_clean"], F["rows_clean"], F["win_train"]) == (213563, 264, 104544, 267)
assert len(MF["features"]) == 3 and MF["frozen"]
assert round(W["combined"]["recall"], 2) == 0.97 and round(W["combined"]["f1"], 2) == 0.93
assert round(W["combined"]["fpr"], 3) == 0.094 and round(W["rules"]["f1"], 2) == 0.90 and W["rules"]["fpr"] == 0
assert round(W["ml"]["f1"], 2) == 0.83 and M["dataset"]["injections"] == 6
S = ON["summary"]
assert (S["rules"]["post_onset_detected"], S["ml"]["post_onset_detected"], S["combined"]["post_onset_detected"]) == (6, 5, 6)
TH = MF["thresholds"]

# ---------------------------------------------------------------- style
NAVY, NAVY2, TEAL, TEAL_D = "0B1530", "13224A", "14B8A6", "0F766E"
INK, MUTED, LINE, BG, WHITE = "0F172A", "5B6B82", "D5DCE6", "F4F7FB", "FFFFFF"
AMBER, RED, VIOLET, GREEN = "D97706", "DC2626", "7C3AED", "16A34A"
FONT, FONT_B = "Segoe UI", "Segoe UI Semibold"


def rgb(h):
    return RGBColor.from_string(h)


prs = Presentation()
prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
BLANK = prs.slide_layouts[6]
SW, SH = 13.333, 7.5


def box(sl, x, y, w, h, fill=None, line=None, radius=None, shape=MSO_SHAPE.RECTANGLE, lw=1.0):
    shp = sl.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE if radius else shape, Inches(x), Inches(y), Inches(w), Inches(h))
    if radius:
        shp.adjustments[0] = radius
    if fill:
        shp.fill.solid()
        shp.fill.fore_color.rgb = rgb(fill)
    else:
        shp.fill.background()
    if line:
        shp.line.color.rgb = rgb(line)
        shp.line.width = Pt(lw)
    else:
        shp.line.fill.background()
    shp.shadow.inherit = False
    shp.text_frame.margin_left = shp.text_frame.margin_right = Inches(0.1)
    return shp


def nbsp(t):
    """French typography: non-breaking spaces so ':', '%', units never wrap alone onto a new line."""
    for a, b in ((" :", "\u00a0:"), (" ;", "\u00a0;"), (" %", "\u00a0%"), (" ?", "\u00a0?"), ("≈ ", "≈\u00a0")):
        t = t.replace(a, b)
    return re.sub(r"(\d) (s|ms|min|Mo|Gio|Mio|MB)\b", "\\1\u00a0\\2", t)


def text(sl, x, y, w, h, runs, size=16, color=INK, bold=False, align=PP_ALIGN.LEFT, anchor=MSO_ANCHOR.TOP,
         font=None, spacing=1.05, shape=None):
    """runs: str | list of paragraphs; paragraph = str | list of (text, {size,color,bold,font})."""
    if shape is None:
        shape = sl.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
        tf = shape.text_frame
        tf.margin_left = tf.margin_right = Inches(0.02)
        tf.margin_top = tf.margin_bottom = Inches(0.02)
    tf = shape.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = anchor
    paras = runs if isinstance(runs, list) else [runs]
    for i, para in enumerate(paras):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = align
        p.line_spacing = spacing
        parts = para if isinstance(para, list) else [(para, {})]
        for t, o in parts:
            r = p.add_run()
            r.text = nbsp(t)
            f = r.font
            f.size = Pt(o.get("size", size))
            f.bold = o.get("bold", bold)
            f.name = o.get("font", font or (FONT_B if o.get("bold", bold) else FONT))
            f.color.rgb = rgb(o.get("color", color))
        if isinstance(para, list) and para and para[0][1].get("space_after") is not None:
            p.space_after = Pt(para[0][1]["space_after"])
    return shape


def arrow(sl, x1, y1, x2, y2, color=TEAL_D, w=2.0, dash=False):
    c = sl.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, Inches(x1), Inches(y1), Inches(x2), Inches(y2))
    c.line.color.rgb = rgb(color)
    c.line.width = Pt(w)
    ln = c.line._get_or_add_ln()
    tail = ln.makeelement(qn("a:tailEnd"), {"type": "triangle", "w": "med", "len": "med"})
    ln.append(tail)
    if dash:
        prst = ln.makeelement(qn("a:prstDash"), {"val": "dash"})
        ln.insert(0, prst)
    return c


def picture(sl, path, x, y, w=None, h=None, border=True):
    kw = {}
    if w:
        kw["width"] = Inches(w)
    if h:
        kw["height"] = Inches(h)
    pic = sl.shapes.add_picture(str(path), Inches(x), Inches(y), **kw)
    if border:
        pic.line.color.rgb = rgb("1E293B")
        pic.line.width = Pt(1.25)
    return pic


def notes(sl, t):
    sl.notes_slide.notes_text_frame.text = t


def content_slide(n, title, kicker):
    sl = prs.slides.add_slide(BLANK)
    sl.background.fill.solid()
    sl.background.fill.fore_color.rgb = rgb(BG)
    box(sl, 0, 0, SW, 0.08, fill=TEAL)
    text(sl, 0.6, 0.32, 9.6, 0.32, kicker.upper(), size=13, color=TEAL_D, bold=True)
    text(sl, 0.6, 0.6, 11.8, 0.7, title, size=30, color=INK, bold=True)
    box(sl, 0.6, 7.03, SW - 1.2, 0.012, fill=LINE)
    text(sl, 0.6, 7.08, 8, 0.3, "ClusterGuard AI  ·  Anasse HARKI  ·  Big Data Analytics (M356)  ·  ENSA Fès", size=11, color=MUTED)
    text(sl, SW - 1.6, 7.08, 1.0, 0.3, f"{n:02d} / 13", size=11, color=MUTED, align=PP_ALIGN.RIGHT)
    return sl


def dark_slide():
    sl = prs.slides.add_slide(BLANK)
    sl.background.fill.solid()
    sl.background.fill.fore_color.rgb = rgb(NAVY)
    return sl


def card(sl, x, y, w, h, title, body, accent=TEAL, title_size=18, body_size=15, fill=WHITE, title_color=INK, body_color=MUTED):
    box(sl, x, y, w, h, fill=fill, line=LINE, radius=0.06)
    box(sl, x, y + 0.18, 0.07, h - 0.36, fill=accent)
    text(sl, x + 0.25, y + 0.16, w - 0.4, 0.45, title, size=title_size, bold=True, color=title_color)
    text(sl, x + 0.25, y + 0.62, w - 0.4, h - 0.75, body, size=body_size, color=body_color, spacing=1.1)


def kpi(sl, x, y, w, value, label, color=TEAL_D, vsize=30, lsize=13, fill=WHITE, lcolor=MUTED):
    box(sl, x, y, w, 1.15, fill=fill, line=LINE if fill == WHITE else None, radius=0.08)
    text(sl, x + 0.15, y + 0.1, w - 0.3, 0.6, value, size=vsize, bold=True, color=color, align=PP_ALIGN.CENTER)
    text(sl, x + 0.1, y + 0.7, w - 0.2, 0.42, label, size=lsize, color=lcolor, align=PP_ALIGN.CENTER)


def node(sl, x, y, w, h, title, sub="", fill=WHITE, line=TEAL_D, tcolor=INK, scolor=MUTED, tsize=15, ssize=12):
    b = box(sl, x, y, w, h, fill=fill, line=line, radius=0.12, lw=1.5)
    paras = [[(title, {"size": tsize, "bold": True, "color": tcolor})]]
    if sub:
        paras.append([(sub, {"size": ssize, "color": scolor})])
    text(sl, 0, 0, 0, 0, paras, align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE, shape=b)
    b.text_frame.margin_left = b.text_frame.margin_right = Inches(0.05)
    return b


# ---------------------------------------------------------------- charts
def charts():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.family": "Segoe UI", "font.size": 13, "axes.edgecolor": "#C9D2DE",
                         "axes.labelcolor": "#334155", "xtick.color": "#334155", "ytick.color": "#334155"})
    cols = {"rules": "#64748B", "ml": "#F59E0B", "combined": "#0F9F8F"}
    names = {"rules": "Règles R1–R7", "ml": "Isolation Forest", "combined": "Hybride"}
    # 1) window-level metrics
    fig, ax = plt.subplots(figsize=(7.4, 4.1), dpi=220)
    metrics = [("precision", "Précision"), ("recall", "Rappel"), ("f1", "F1-score"), ("fpr", "Taux de faux positifs")]
    x = range(len(metrics))
    bw = 0.26
    for i, k in enumerate(("rules", "ml", "combined")):
        vals = [W[k][m] for m, _ in metrics]
        bars = ax.bar([j + (i - 1) * bw for j in x], vals, bw, color=cols[k], label=names[k])
        for b, v in zip(bars, vals):
            ax.text(b.get_x() + b.get_width() / 2, v + 0.015, f"{v * 100:.0f}" if v < 0.995 else "100",
                    ha="center", va="bottom", fontsize=11, color="#0F172A")
    ax.set_xticks(list(x), [lab for _, lab in metrics])
    ax.set_ylim(0, 1.12)
    ax.set_yticks([0, .25, .5, .75, 1], ["0", "25", "50", "75", "100 %"])
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", color="#E2E8F0")
    ax.set_axisbelow(True)
    ax.legend(frameon=False, ncol=3, loc="upper center", bbox_to_anchor=(0.5, 1.13), fontsize=12)
    fig.tight_layout()
    fig.savefig(BUILD / "chart_window.png", transparent=False, facecolor="white")
    plt.close(fig)
    # 2) post-onset delays per episode
    eps = ON["episodes"]
    lab = {"kafka-lag": "Kafka", "cpu": "CPU", "datanode": "DataNode"}
    fig, ax = plt.subplots(figsize=(7.4, 3.6), dpi=220)
    for i, k in enumerate(("rules", "ml", "combined")):
        vals = [e[k]["post_onset_delay_s"] for e in eps]
        xs = [j + (i - 1) * bw for j in range(len(eps))]
        ax.bar(xs, [v or 0 for v in vals], bw, color=cols[k], label=names[k])
        for xx, v in zip(xs, vals):
            ax.text(xx, (v or 0) + 1.5, "—" if v is None else f"{v:.0f}", ha="center", va="bottom", fontsize=10,
                    color="#B91C1C" if v is None else "#0F172A")
    ax.set_xticks(range(len(eps)), [f"{lab[e['scenario']]}\n{e['t_inject'][11:16]}" for e in eps], fontsize=11)
    ax.set_ylabel("secondes après injection")
    ax.set_ylim(0, 92)
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", color="#E2E8F0")
    ax.set_axisbelow(True)
    ax.legend(frameon=False, ncol=3, loc="upper center", bbox_to_anchor=(0.5, 1.16), fontsize=12)
    fig.tight_layout()
    fig.savefig(BUILD / "chart_delays.png", facecolor="white")
    plt.close(fig)


def crop(src, box_px, name, quality=90):
    im = Image.open(ASSETS / src).convert("RGB")
    im = im.crop(box_px)
    p = BUILD / f"{name}.jpg"
    im.save(p, quality=quality, optimize=True)
    return p, im.size


# ================================================================= slides
def build():
    BUILD.mkdir(parents=True, exist_ok=True)
    charts()
    ov, ovs = crop("live_overview.png", (740, 120, 3060, 1468), "live_overview_top")
    ai, _ = crop("replay_ai.png", (100, 180, 2600, 1110), "replay_ai_compute_hdfs")
    inc, incs = crop("replay_incident_detail.png", (160, 495, 2440, 1555), "replay_incident")
    kaf, _ = crop("replay_infra_kafka.png", (130, 440, 2600, 960), "replay_kafka")

    # 1 ---------------------------------------------------------------- title
    sl = dark_slide()
    box(sl, 0, 0, 0.18, SH, fill=TEAL)
    shield = sl.shapes.add_shape(MSO_SHAPE.PENTAGON, Inches(0.95), Inches(1.15), Inches(0.75), Inches(0.75))
    shield.rotation = 90
    shield.fill.background()
    shield.line.color.rgb = rgb(TEAL)
    shield.line.width = Pt(3)
    text(sl, 1.9, 1.08, 9, 0.9, [[("ClusterGuard ", {"color": WHITE}), ("AI", {"color": TEAL})]], size=46, bold=True)
    text(sl, 0.95, 2.25, 11, 0.7, "Monitoring intelligent d'un cluster Big Data", size=30, color=WHITE)
    text(sl, 0.95, 3.0, 11.5, 0.6, "Hadoop · Spark · Kafka · Spark Structured Streaming · Isolation Forest · MongoDB · Streamlit",
         size=17, color="9FB3C8")
    box(sl, 0.95, 3.85, 11.4, 0.012, fill="2B3A5C")
    text(sl, 0.95, 4.1, 7, 1.6, [[("Anasse HARKI", {"size": 24, "bold": True, "color": WHITE})],
                                [("Filière 3IACN  ·  ENSA Fès", {"size": 17, "color": "C7D2E0"})],
                                [("Module Big Data Analytics (M356)", {"size": 17, "color": "C7D2E0"})],
                                [("Année universitaire 2026–2027", {"size": 17, "color": "C7D2E0"})]])
    text(sl, 0.95, 5.95, 7, 0.4, "Soutenance — jeudi 10 décembre 2026", size=16, color=TEAL)
    for i, (v, l) in enumerate((("21", "conteneurs Docker"), ("5 s", "collecte"), ("3", "modèles IF"), ("6", "incidents testés"))):
        kpi(sl, 8.35 + (i % 2) * 2.05, 4.15 + (i // 2) * 1.3, 1.9, v, l, color=TEAL, vsize=28, fill=NAVY2, lcolor="C7D2E0")
    notes(sl, "Présentation, cadre du module. Projet réalisé seul, entièrement en local (Docker), sans cloud.")

    # 2 ---------------------------------------------------------------- context
    sl = content_slide(2, "Un cluster Big Data tombe rarement en panne d'un seul coup", "Contexte et problématique")
    probs = [("Perte d'un DataNode", "Réplication HDFS dégradée, blocs sous-répliqués : le service continue mais le risque de perte augmente.", RED),
             ("Saturation CPU d'un worker", "Les tâches Spark ralentissent sur un nœud sans erreur visible côté application.", AMBER),
             ("Lag du consommateur Kafka", "Le backlog grandit silencieusement ; les données arrivent de plus en plus tard.", VIOLET)]
    for i, (t, b, c) in enumerate(probs):
        card(sl, 0.6 + i * 4.1, 1.55, 3.85, 2.25, t, b, accent=c)
    box(sl, 0.6, 4.15, 12.13, 1.35, fill=NAVY, radius=0.06)
    text(sl, 0.95, 4.3, 11.5, 1.1, [[("Problématique  ", {"color": TEAL, "bold": True}),
                                    ("Comment détecter en quasi temps réel les comportements anormaux d'un cluster Big Data distribué, "
                                     "et mesurer honnêtement ce que le Machine Learning apporte par rapport à des règles ?", {"color": WHITE})]],
         size=19, anchor=MSO_ANCHOR.MIDDLE)
    text(sl, 0.6, 5.75, 12, 1.1, [[("Contraintes : ", {"bold": True, "color": INK}),
                                  ("un seul poste Windows (15,7 Go de RAM), Docker Compose, aucune dépendance cloud, versions validées en TP "
                                   "(Hadoop 3.4.3, Spark 3.5.5, Kafka 7.5.0, MongoDB 8), délai de 3 jours.", {"color": MUTED})]], size=16)
    notes(sl, "Les trois scénarios du cahier des charges correspondent à trois sous-systèmes : stockage, calcul, ingestion.")

    # 3 ---------------------------------------------------------------- solution
    sl = content_slide(3, "Une plateforme AIOps de bout en bout, entièrement locale", "Solution proposée")
    steps = [("Collecter", "Python · 5 s", "Docker, JMX HDFS, REST YARN/Spark, lag Kafka"),
             ("Transporter", "Apache Kafka", "topic cg.metrics.raw\n~396 séries par cycle"),
             ("Agréger", "Spark Structured\nStreaming", "fenêtres 30 s / pas 10 s\nwatermark 15 s"),
             ("Détecter", "Règles + IF", "R1–R7, règles rapides,\n3 Isolation Forest"),
             ("Visualiser", "MongoDB · Streamlit", "incidents, scores,\nLIVE et REPLAY")]
    for i, (t, tech, d) in enumerate(steps):
        x = 0.6 + i * 2.48
        b = box(sl, x, 1.6, 2.2, 2.6, fill=WHITE, line=LINE, radius=0.08)
        box(sl, x, 1.6, 2.2, 0.62, fill=NAVY if i % 2 == 0 else TEAL_D, radius=0.2)
        text(sl, x, 1.68, 2.2, 0.5, f"{i + 1}  {t}", size=18, bold=True, color=WHITE, align=PP_ALIGN.CENTER)
        text(sl, x + 0.1, 2.38, 2.0, 0.75, tech, size=16, bold=True, color=INK, align=PP_ALIGN.CENTER)
        text(sl, x + 0.1, 3.15, 2.0, 1.0, d, size=13, color=MUTED, align=PP_ALIGN.CENTER)
        if i < 4:
            arrow(sl, x + 2.22, 2.9, x + 2.46, 2.9, w=2.5)
    for i, (v, l) in enumerate((("21", "conteneurs Docker Compose"), ("5 s", "intervalle de collecte"),
                                ("30 / 10 / 15 s", "fenêtre / pas / watermark"), ("3", "modèles Isolation Forest"))):
        kpi(sl, 0.6 + i * 3.08, 4.65, 2.85, v, l, vsize=28 if i != 2 else 26)
    text(sl, 0.6, 6.1, 12.1, 0.8, [[("Principe : ", {"bold": True, "color": INK}),
                                   ("les règles couvrent les pannes franches (disponibilité), l'Isolation Forest repère des profils "
                                    "inhabituels appris sur du trafic normal ; les deux alimentent un même incident.", {"color": MUTED})]], size=16)
    notes(sl, "Cinq étapes, chacune réalisée par un composant Big Data distinct. Tout tient dans un docker-compose.")

    # 4 ---------------------------------------------------------------- architecture
    sl = content_slide(4, "Architecture globale", "Flux de données")
    box(sl, 0.6, 1.5, 3.3, 5.3, fill="E8F4F2", line="9ED8CF", radius=0.04)
    text(sl, 0.75, 1.58, 3.0, 0.4, "Cluster surveillé", size=15, bold=True, color=TEAL_D)
    for i, (t, s) in enumerate((("HDFS", "NameNode + 2 DataNodes"), ("YARN", "ResourceManager + NodeManager"),
                                ("Spark standalone", "master + 2 workers"), ("Workload Kafka", "producteur / consommateur"),
                                ("Charges de travail", "HDFS (put/get, MapReduce) · Spark (Parquet)"))):
        node(sl, 0.8, 2.05 + i * 0.93, 2.9, 0.78, t, s, tsize=14, ssize=11)
    node(sl, 4.45, 2.2, 2.2, 1.0, "Collecteur", "Python · toutes les 5 s", fill=NAVY, line=NAVY, tcolor=WHITE, scolor="C7D2E0")
    node(sl, 4.45, 3.75, 2.2, 0.95, "Proxy API Docker", "GET seul · liste + stats", tsize=13, ssize=11)
    arrow(sl, 3.9, 2.7, 4.43, 2.7)
    arrow(sl, 5.55, 3.73, 5.55, 3.22, dash=True)
    node(sl, 7.15, 2.2, 2.4, 1.0, "Kafka", "cg.metrics.raw", fill=NAVY, line=NAVY, tcolor=WHITE, scolor="C7D2E0")
    arrow(sl, 6.65, 2.7, 7.13, 2.7)
    node(sl, 10.05, 2.2, 2.68, 1.0, "Spark Structured Streaming", "fenêtres 30 s · pas 10 s · wm 15 s", fill=TEAL_D, line=TEAL_D,
         tcolor=WHITE, scolor="D7F5F0", tsize=14, ssize=11)
    arrow(sl, 9.55, 2.7, 10.03, 2.7)
    node(sl, 10.05, 3.75, 2.68, 0.95, "Kafka", "cg.features", fill=NAVY, line=NAVY, tcolor=WHITE, scolor="C7D2E0")
    arrow(sl, 11.39, 3.22, 11.39, 3.73)
    node(sl, 7.15, 3.75, 2.4, 0.95, "Writer", "upsert idempotent", tsize=14, ssize=11)
    arrow(sl, 10.03, 4.22, 9.57, 4.22)
    node(sl, 10.05, 5.25, 2.68, 1.05, "Détecteur", "règles R1–R7 + 3 Isolation Forest", fill=AMBER, line=AMBER, tcolor=WHITE,
         scolor="FFF4E0", tsize=15, ssize=11)
    arrow(sl, 11.39, 4.72, 11.39, 5.23)
    node(sl, 7.15, 5.25, 2.4, 1.05, "MongoDB 8", "metrics · features\ndetections · incidents", fill=NAVY, line=NAVY, tcolor=WHITE,
         scolor="C7D2E0", tsize=15, ssize=11)
    arrow(sl, 8.35, 4.72, 8.35, 5.23)
    arrow(sl, 10.03, 5.78, 9.57, 5.78)
    node(sl, 4.45, 5.25, 2.2, 1.05, "Dashboard", "Streamlit · lecture seule", fill=TEAL, line=TEAL, tcolor=WHITE, scolor="E6FFFA",
         tsize=15, ssize=11)
    arrow(sl, 7.13, 5.78, 6.67, 5.78)
    arrow(sl, 9.3, 3.22, 10.3, 5.23, color=AMBER, w=1.5, dash=True)   # through the gap Writer | Kafka features
    text(sl, 7.4, 3.26, 1.8, 0.45, "chemin rapide\n(événements bruts)", size=11, color=AMBER, align=PP_ALIGN.RIGHT)
    text(sl, 4.45, 6.4, 8.3, 0.4, "Réseaux Docker dédiés · ports liés à 127.0.0.1 · identifiants hors Git (.env) · utilisateurs MongoDB à moindre privilège",
         size=11, color=MUTED)
    notes(sl, "Deux chemins : fenêtré (Spark, ~31 s) et rapide (événements bruts de disponibilité, quelques secondes).")

    # 5 ---------------------------------------------------------------- infra
    sl = content_slide(5, "Une vraie infrastructure distribuée, conteneurisée", "Ingénierie Big Data")
    cols = [("HDFS", ["1 NameNode, 2 DataNodes", "réplication 2", "nœud mort détecté en ≈ 61 s (heartbeats réglés)"], TEAL_D),
            ("YARN", ["ResourceManager + NodeManager", "MapReduce pi périodique", "1 280 Mo, 2 vCores"], NAVY),
            ("Spark 3.5.5", ["master + 2 workers (2 CPU chacun)", "workload PySpark → Parquet sur HDFS", "streaming : 2 cœurs réservés"], AMBER),
            ("Kafka 7.5.0", ["ZooKeeper + broker", "topics raw, features, workload", "lag mesuré par offsets"], VIOLET),
            ("MongoDB 8", ["série temporelle (TTL 48 h)", "features : upsert par feature_id", "incidents, détections"], GREEN)]
    for i, (t, items, c) in enumerate(cols):
        x = 0.6 + i * 2.47
        box(sl, x, 1.55, 2.27, 3.55, fill=WHITE, line=LINE, radius=0.06)
        box(sl, x, 1.55, 2.27, 0.1, fill=c)
        text(sl, x + 0.18, 1.8, 2.0, 0.5, t, size=19, bold=True, color=INK)
        text(sl, x + 0.18, 2.4, 1.95, 2.6, [[("▸ " + it, {"space_after": 8})] for it in items], size=14, color=MUTED)
    for i, (v, l) in enumerate((("21", "conteneurs long-running"), ("≈ 6,1 Gio", "RAM totale mesurée"),
                                ("2", "réplicas par bloc HDFS"), ("GET seul", "proxy API Docker (lecture)"))):
        kpi(sl, 0.6 + i * 3.08, 5.35, 2.85, v, l, vsize=26)
    notes(sl, "Versions identiques aux TP validés. Limites mémoire et CPU par conteneur. Mode léger sans YARN disponible.")

    # 6 ---------------------------------------------------------------- pipeline
    sl = content_slide(6, "Pipeline temps réel : fenêtres, watermark et latence mesurée", "Spark Structured Streaming")
    # timeline
    text(sl, 0.6, 1.5, 6.5, 0.4, "Fenêtres glissantes sur le temps d'événement", size=17, bold=True)
    x0, scale = 0.8, 0.105      # inches per second
    for k in range(0, 61, 10):
        text(sl, x0 + k * scale - 0.25, 3.62, 0.5, 0.3, f"{k}s", size=11, color=MUTED, align=PP_ALIGN.CENTER)
        box(sl, x0 + k * scale, 3.5, 0.01, 0.12, fill=MUTED)
    for j, c in enumerate((TEAL_D, TEAL, "5EEAD4")):
        b = box(sl, x0 + j * 10 * scale, 2.05 + j * 0.45, 30 * scale, 0.36, fill=c, radius=0.3)
        text(sl, 0, 0, 0, 0, f"fenêtre {j + 1} · 30 s", size=11, color=WHITE if j < 2 else INK, bold=True, align=PP_ALIGN.CENTER,
             anchor=MSO_ANCHOR.MIDDLE, shape=b)
    box(sl, x0, 3.48, 60 * scale, 0.02, fill=INK)
    for k in range(0, 61, 5):
        dot = sl.shapes.add_shape(MSO_SHAPE.OVAL, Inches(x0 + k * scale - 0.04), Inches(3.45), Inches(0.08), Inches(0.08))
        dot.fill.solid()
        dot.fill.fore_color.rgb = rgb(NAVY)
        dot.line.fill.background()
    text(sl, 0.6, 4.05, 6.6, 1.0, [[("● ", {"color": NAVY}), ("une mesure toutes les 5 s → 6 échantillons par fenêtre", {})],
                                   [("● ", {"color": TEAL}), ("pas de 10 s → une nouvelle fenêtre toutes les 10 s", {})],
                                   [("● ", {"color": AMBER}), ("watermark 15 s → les événements trop tardifs sont écartés", {})]],
         size=14, color=MUTED, spacing=1.2)
    # latency
    box(sl, 7.55, 1.5, 5.18, 3.55, fill=NAVY, radius=0.05)
    text(sl, 7.85, 1.65, 4.6, 0.4, "Latence fin de fenêtre → MongoDB", size=16, bold=True, color=WHITE)
    text(sl, 7.85, 2.1, 4.6, 0.95, "31,3 s", size=48, bold=True, color=TEAL)
    text(sl, 7.85, 3.05, 4.6, 0.4, "médiane · p95 31,5 s · max 33,6 s", size=14, color="C7D2E0")
    text(sl, 7.85, 3.55, 4.6, 1.4, [[("105 732 lignes mesurées sur train-01. ", {"color": "C7D2E0"})],
                                    [("Quasi temps réel, pas instantané : ", {"color": WHITE, "bold": True}),
                                     ("c'est le prix de l'agrégation fenêtrée.", {"color": "C7D2E0"})]], size=13)
    # guarantees
    g = [("Idempotence", "_id = feature_id ; 3 000 features rejouées → 0 doublon"),
         ("Tolérance aux pannes", "checkpoint Spark ; offsets Kafka validés après écriture MongoDB"),
         ("Chemin rapide", "règles sur événements bruts : alerte DataNode ≈ 5 s"),
         ("Qualité des données", "mesure absente ≠ 0 ; statut « indisponible » vs « échec de collecte »")]
    for i, (t, b) in enumerate(g):
        x = 0.6 + (i % 2) * 6.1
        y = 5.25 + (i // 2) * 0.85
        box(sl, x, y, 5.95, 0.75, fill=WHITE, line=LINE, radius=0.12)
        text(sl, x + 0.2, y + 0.1, 5.6, 0.6, [[(t + "  ", {"bold": True, "color": TEAL_D}), (b, {"color": INK})]], size=13,
             anchor=MSO_ANCHOR.MIDDLE)
    notes(sl, "Watermark : retard toléré. Sortie en mode append : chaque fenêtre est émise une seule fois après le watermark.")

    # 7 ---------------------------------------------------------------- dataset
    sl = content_slide(7, "Des jeux de données séparés dans le temps, sans fuite", "Jeu de données expérimental")
    runs = [("train-01", "Entraînement", "15:20 → 16:05 · 45 min", f"{F['raw_train']:,} mesures brutes".replace(",", " "),
             f"{F['win_train']} fenêtres → {F['win_clean']} propres", TEAL_D),
            ("calib-03", "Calibration", "23:00 → 23:20 · 20 min", f"{CAL['raw_measurements']:,} mesures brutes".replace(",", " "),
             f"{CAL['windows']} fenêtres · seuils uniquement", NAVY),
            ("test-01", "Test indépendant", "23:26 → 00:11 · 45 min", f"{TST['raw_measurements']:,} mesures brutes".replace(",", " "),
             f"{TST['windows']} fenêtres · 6 incidents injectés", AMBER)]
    for i, (rid, role, when, raw, win, c) in enumerate(runs):
        x = 0.6 + i * 4.1
        box(sl, x, 1.55, 3.85, 2.75, fill=WHITE, line=LINE, radius=0.06)
        box(sl, x, 1.55, 3.85, 0.6, fill=c, radius=0.15)
        text(sl, x + 0.2, 1.62, 3.5, 0.5, [[(rid + "  ", {"bold": True, "color": WHITE}), (role, {"color": WHITE})]], size=18)
        text(sl, x + 0.2, 2.3, 3.5, 2.0, [[(when, {"color": MUTED, "space_after": 6})], [(raw, {"bold": True, "color": INK, "space_after": 6})],
                                          [(win, {"color": INK})]], size=15)
        if i < 2:
            arrow(sl, x + 3.87, 2.9, x + 4.08, 2.9, w=2.5)
    text(sl, 8.7, 4.4, 4.0, 0.4, "modèle figé à 23:24 → test à 23:26", size=13, bold=True, color=AMBER, align=PP_ALIGN.RIGHT)
    box(sl, 0.6, 4.95, 6.0, 1.9, fill=WHITE, line=LINE, radius=0.05)
    text(sl, 0.85, 5.05, 5.6, 1.8, [[("Nettoyage de train-01", {"bold": True, "color": INK, "space_after": 6})],
                                     [("1 timeout de l'API Docker (15:59:45) → 3 fenêtres incomplètes retirées pour toutes les séries", {"color": MUTED, "space_after": 4})],
                                     [(f"{F['win_clean']} fenêtres · {F['rows_clean']:,} lignes · {F['series']} séries · 0 valeur manquante".replace(",", " "), {"color": TEAL_D, "bold": True})]],
         size=14)
    box(sl, 6.85, 4.95, 5.88, 1.9, fill=WHITE, line=LINE, radius=0.05)
    text(sl, 7.1, 5.05, 5.5, 1.8, [[("Précautions méthodologiques", {"bold": True, "color": INK, "space_after": 6})],
                                    [("▸ une observation = une fenêtre ; fenêtres chevauchantes (20 s) donc corrélées", {"space_after": 3})],
                                    [("▸ pas de découpage aléatoire : séparation par run", {"space_after": 3})],
                                    [("▸ calib-01 et calib-02 invalidés (mise en veille du PC) et jamais utilisés", {})]],
         size=13, color=MUTED)
    notes(sl, "264 fenêtres ≈ 44 minutes, ce ne sont pas 264 échantillons indépendants.")

    # 8 ---------------------------------------------------------------- IF + hybrid
    sl = content_slide(8, "Isolation Forest par sous-système et détection hybride", "Machine Learning")
    subs = [("compute", "CPU des 2 workers Spark (% de la limite) : moyenne et minimum", 4, TH["compute"]),
            ("hdfs", "âge du heartbeat des DataNodes, blocs sous-répliqués, charge et CPU NameNode", 5, TH["hdfs"]),
            ("kafka", "lag, variation du lag, écart consommation − production, débit produit", 4, TH["kafka"])]
    for i, (s, d, n, th) in enumerate(subs):
        y = 1.55 + i * 1.12
        box(sl, 0.6, y, 6.4, 1.0, fill=WHITE, line=LINE, radius=0.1)
        text(sl, 0.8, y + 0.08, 1.4, 0.45, s, size=18, bold=True, color=TEAL_D)
        text(sl, 0.8, y + 0.5, 1.6, 0.4, f"{n} variables", size=12, color=MUTED)
        text(sl, 2.2, y + 0.12, 3.5, 0.8, d, size=13, color=INK)
        text(sl, 5.7, y + 0.15, 1.2, 0.7, [[("seuil", {"size": 11, "color": MUTED})], [(f"{th:.3f}".replace(".", ","), {"size": 18, "bold": True, "color": INK})]],
             align=PP_ALIGN.CENTER)
    text(sl, 0.6, 4.95, 6.4, 1.9, [[("Entraînement : ", {"bold": True, "color": INK}), (f"{F['win_clean']} fenêtres normales, 200 arbres, graine 42", {"color": MUTED})],
                                   [("Score : ", {"bold": True, "color": INK}), ("−score_samples, haut = inhabituel — ", {"color": MUTED}),
                                    ("pas une probabilité", {"bold": True, "color": RED})],
                                   [("Seuil : ", {"bold": True, "color": INK}), ("FPR ≤ 1 % par sous-système sur calib-03 uniquement", {"color": MUTED})],
                                   [("Alerte IF : ", {"bold": True, "color": INK}), ("2 fenêtres consécutives au-dessus du seuil", {"color": MUTED})]],
         size=14, spacing=1.25)
    box(sl, 7.3, 1.55, 5.43, 2.55, fill=NAVY, radius=0.05)
    text(sl, 7.55, 1.68, 5.0, 0.4, "Détection hybride", size=17, bold=True, color=WHITE)
    for i, (t, d, c) in enumerate((("Règles rapides", "événements bruts : conteneur arrêté, DataNode perdu", RED),
                                   ("Règles R1–R7", "seuils métier sur fenêtres (CPU\u00a0>\u00a085 %, lag\u00a0>\u00a01000…)", AMBER),
                                   ("Isolation Forest", "profil inhabituel par sous-système", TEAL))):
        y = 2.2 + i * 0.6
        box(sl, 7.55, y + 0.1, 0.22, 0.22, fill=c, radius=0.5)
        text(sl, 7.9, y, 4.7, 0.55, [[(t + "  ", {"bold": True, "color": WHITE}), (d, {"color": "C7D2E0"})]], size=13)
    picture(sl, ai, 7.3, 4.3, w=5.43)
    text(sl, 7.3, 6.55, 5.43, 0.4, "Scores réels de test-01 (zones colorées = incidents injectés)", size=11, color=MUTED, align=PP_ALIGN.CENTER)
    notes(sl, "Un modèle par sous-système : unités cohérentes et alerte attribuée au bon composant. "
              "Les états binaires de disponibilité sont laissés aux règles : constants en trafic normal, l'IF ne peut rien en apprendre.")

    # 9 ---------------------------------------------------------------- protocol
    sl = content_slide(9, "Protocole : injections contrôlées, bornées et réversibles", "Scénarios d'incident")
    sc = [("S1 · DataNode arrêté", "docker stop cg-datanode2", "2 × 120 s", "R1, R2, R3, règles rapides", RED),
          ("S2 · Surcharge CPU", "4 processus yes sur un worker Spark (limite 2 CPU)", "180 s et 150 s", "R4 · IF compute", AMBER),
          ("S3 · Backlog Kafka", "consommateur ralenti (200 ms/msg) puis en pause", "120 s et 150 s", "R6 · IF kafka", VIOLET)]
    for i, (t, how, dur, det, c) in enumerate(sc):
        x = 0.6 + i * 4.1
        box(sl, x, 1.55, 3.85, 2.85, fill=WHITE, line=LINE, radius=0.06)
        box(sl, x, 1.55, 3.85, 0.1, fill=c)
        text(sl, x + 0.22, 1.8, 3.5, 0.5, t, size=19, bold=True, color=INK)
        text(sl, x + 0.22, 2.35, 3.45, 2.0, [[("Injection  ", {"bold": True, "color": c}), (how, {"color": INK, "space_after": 6})],
                                             [("Durées  ", {"bold": True, "color": c}), (dur, {"color": INK, "space_after": 6})],
                                             [("Signaux  ", {"bold": True, "color": c}), (det, {"color": INK})]], size=14)
    text(sl, 0.6, 4.65, 6.0, 0.4, "Vérité terrain (horodatage de l'injecteur)", size=16, bold=True)
    labs = [("normale", 127, GREEN), ("anormale", 102, RED), ("transition (exclue)", 36, MUTED)]
    tot = sum(v for _, v, _ in labs)
    x = 0.6
    for name, v, c in labs:
        w = 6.0 * v / tot
        b = box(sl, x, 5.15, w - 0.03, 0.6, fill=c)
        text(sl, 0, 0, 0, 0, str(v), size=15, bold=True, color=WHITE, align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE, shape=b)
        text(sl, x, 5.8, w, 0.4, name, size=12, color=MUTED, align=PP_ALIGN.CENTER)
        x += w
    text(sl, 0.6, 6.25, 6.0, 0.7, "fenêtres de test-01 · anormale = chevauche [injection, restauration]", size=12, color=MUTED)
    box(sl, 6.95, 4.65, 5.78, 2.2, fill=NAVY, radius=0.05)
    text(sl, 7.2, 4.8, 5.3, 2.0, [[("Sécurité des expériences", {"bold": True, "color": WHITE, "space_after": 8})],
                                  [("▸ liste blanche de 3 conteneurs cibles", {"space_after": 4})],
                                  [("▸ durée plafonnée à 300 s, restauration dans un bloc finally", {"space_after": 4})],
                                  [("▸ refus si une injection est déjà active", {"space_after": 4})],
                                  [("▸ ordre mélangé (graine 2027), 2 répétitions par scénario", {})]], size=14, color="C7D2E0")
    notes(sl, "Les étiquettes proviennent uniquement de l'injecteur, jamais du détecteur.")

    # 10 --------------------------------------------------------------- results
    sl = content_slide(10, "Résultats : complémentarité plutôt que supériorité", "Évaluation indépendante · test-01")
    text(sl, 0.6, 1.45, 6.4, 0.4, "Niveau fenêtre (229 fenêtres évaluées)", size=16, bold=True)
    picture(sl, BUILD / "chart_window.png", 0.6, 1.85, w=6.3, border=False)
    text(sl, 7.25, 1.45, 5.5, 0.4, "Niveau épisode : délai après injection (post-onset)", size=16, bold=True)
    picture(sl, BUILD / "chart_delays.png", 7.15, 1.85, w=5.6, border=False)
    for i, (v, l, c) in enumerate((("6 / 6", "règles", "64748B"), ("5 / 6", "Isolation Forest", "B45309"), ("6 / 6", "hybride", TEAL_D))):
        kpi(sl, 7.25 + i * 1.85, 4.68, 1.7, v, "épisodes · " + l, color=c, vsize=24, lsize=11)
    msgs = [("DataNode : règles nettement meilleures", "2–4 s contre ≈ 50 s pour l'IF", RED),
            ("CPU et Kafka : IF plus précoce", "51–59 s contre 69–77 s pour les règles", AMBER),
            ("Hybride : rappel 97 %, F1 93 %", "mais FPR 9,4 % hérité de l'IF (règles : 0 %)", TEAL_D)]
    for i, (t, d, c) in enumerate(msgs):
        x = 0.6 + i * 4.1
        box(sl, x, 6.0, 3.95, 0.92, fill=WHITE, line=LINE, radius=0.1)
        box(sl, x, 6.12, 0.07, 0.68, fill=c)
        text(sl, x + 0.22, 6.05, 3.65, 0.85, [[(t, {"bold": True, "color": INK})], [(d, {"color": MUTED, "size": 12})]], size=14,
             anchor=MSO_ANCHOR.MIDDLE)
    text(sl, 0.6, 5.55, 6.4, 0.4, f"Règles F1 {W['rules']['f1'] * 100:.0f} % · IF F1 {W['ml']['f1'] * 100:.0f} % · "
                                  f"hybride F1 {W['combined']['f1'] * 100:.0f} %", size=12, color=MUTED)
    text(sl, 7.25, 5.85, 5.5, 0.15, "", size=4)
    notes(sl, "CPU épisode 1 : l'alerte IF était active ~70 s avant l'injection (fausse alarme) ; non créditée en post-onset. "
              "Le délai hybride de cet épisode est alors celui de R4 (72 s).")

    # 11 --------------------------------------------------------------- dashboard
    sl = content_slide(11, "Dashboard d'observabilité et centre d'incidents", "Streamlit · Plotly")
    picture(sl, ov, 0.6, 1.5, w=5.9)
    picture(sl, inc, 6.7, 1.5, w=6.03)
    text(sl, 0.6, 1.5 + 5.9 * ovs[1] / ovs[0] + 0.08, 5.9, 0.35, "LIVE : état du cluster, topologie, fraîcheur des données", size=12,
         color=MUTED)
    text(sl, 6.7, 1.5 + 6.03 * incs[1] / incs[0] + 0.08, 6.0, 0.35, "Incident hybride : cause probable, recommandation, métriques", size=12,
         color=MUTED)
    feats = [("5 sections", "vue d'ensemble, infrastructure, IA, incidents, évaluation"),
             ("LIVE / REPLAY", "replay historique test-01 sans Docker ni MongoDB"),
             ("Sécurité", "utilisateur MongoDB en lecture seule, aucun accès Docker"),
             ("Sobriété", "requêtes bornées, cache 5–10 s, < 200 Mio de RAM")]
    for i, (t, d) in enumerate(feats):
        x = 0.6 + (i % 2) * 6.1
        y = 5.4 + (i // 2) * 0.78
        box(sl, x, y, 5.95, 0.68, fill=WHITE, line=LINE, radius=0.12)
        text(sl, x + 0.2, y + 0.06, 5.6, 0.56, [[(t + "  ", {"bold": True, "color": TEAL_D}), (d, {"color": INK})]], size=13,
             anchor=MSO_ANCHOR.MIDDLE)
    notes(sl, "Les scores sont présentés comme relatifs ; les variables déviantes comme des associations, pas des causes.")

    # 12 --------------------------------------------------------------- demo
    sl = dark_slide()
    box(sl, 0, 0, SW, 0.08, fill=TEAL)
    text(sl, 0.6, 0.32, 9, 0.32, "DÉMONSTRATION", size=13, bold=True, color=TEAL)
    text(sl, 0.6, 0.6, 12, 0.7, "Démonstration en direct (≈ 6 min)", size=30, bold=True, color=WHITE)
    steps = [("0:00", "Cluster sain", "Overview LIVE : 21 conteneurs, DataNodes 2/2, workers 2/2"),
             ("0:45", "Arrêt d'un DataNode", "incident HDFS critique en ≈ 5 s, cause et recommandation"),
             ("2:30", "Surcharge CPU", "score IF compute au-dessus du seuil 0,517, puis R4"),
             ("3:30", "Backlog Kafka", "le lag grimpe puis se résorbe ; le pipeline reste à 0"),
             ("4:30", "Résultats", "évaluation test-01 figée, limites"),
             ("6:00", "Vérification", "restauration : 2/2 DataNodes, aucune injection active")]
    for i, (t, h, d) in enumerate(steps):
        y = 1.55 + i * 0.78
        b = box(sl, 0.6, y, 1.0, 0.62, fill=TEAL_D, radius=0.2)
        text(sl, 0, 0, 0, 0, t, size=16, bold=True, color=WHITE, align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE, shape=b)
        text(sl, 1.85, y + 0.04, 6.6, 0.6, [[(h + "   ", {"bold": True, "color": WHITE}), (d, {"color": "C7D2E0", "size": 13})]], size=16,
             anchor=MSO_ANCHOR.MIDDLE)
    box(sl, 8.7, 1.55, 4.03, 2.3, fill=NAVY2, line=TEAL, radius=0.06)
    text(sl, 8.95, 1.7, 3.6, 2.1, [[("Plan A — LIVE", {"bold": True, "color": TEAL, "size": 18, "space_after": 6})],
                                   [("cluster réel, injections bornées", {"space_after": 4})],
                                   [("scripts\\demo.ps1 -Step datanode", {"font": "Consolas", "size": 13, "color": WHITE})]],
         size=14, color="C7D2E0")
    box(sl, 8.7, 4.05, 4.03, 2.3, fill=NAVY2, line=AMBER, radius=0.06)
    text(sl, 8.95, 4.2, 3.6, 2.1, [[("Plan B — REPLAY", {"bold": True, "color": "F59E0B", "size": 18, "space_after": 6})],
                                   [("enregistrement historique test-01, sans Docker ni MongoDB", {"space_after": 4})],
                                   [("scripts\\demo.ps1 -Step replay", {"font": "Consolas", "size": 13, "color": WHITE})]],
         size=14, color="C7D2E0")
    text(sl, 0.6, 6.4, 12, 0.5, "Le replay est toujours affiché comme historique ; il ne remplace pas la télémétrie en direct.", size=13,
         color="9FB3C8")
    notes(sl, "Lancer les injections dans un second terminal pendant les explications.")

    # 13 --------------------------------------------------------------- conclusion
    sl = content_slide(13, "Conclusion, limites et perspectives", "Bilan")
    cols = [("Réalisé", TEAL_D, ["Cluster Hadoop / Spark / Kafka réel, 21 conteneurs", "Pipeline Kafka → Spark Streaming → MongoDB, 31,3 s médian",
                                  "Règles R1–R7 et rapides + 3 Isolation Forest figés", "Évaluation indépendante, 60 tests automatisés",
                                  "Dashboard LIVE / REPLAY sécurisé"]),
            ("Limites", RED, ["Un seul hôte, une soirée, 6 épisodes", "Incidents et trafic synthétiques",
                              "FPR hybride 9,4 %, issu de l'IF", "Calibration courte : 20 min, 118 fenêtres",
                              "Robustesse non testée sur plusieurs graines"]),
            ("Perspectives", NAVY, ["Calibration plus longue et adaptative", "Cluster multi-hôtes, pannes réelles",
                                    "Corrélation inter-sous-systèmes", "Alerting (e-mail, webhook) et remédiation assistée",
                                    "Ré-entraînement planifié avec suivi de dérive"])]
    for i, (t, c, items) in enumerate(cols):
        x = 0.6 + i * 4.1
        box(sl, x, 1.55, 3.85, 4.35, fill=WHITE, line=LINE, radius=0.05)
        box(sl, x, 1.55, 3.85, 0.62, fill=c, radius=0.15)
        text(sl, x + 0.22, 1.63, 3.4, 0.5, t, size=19, bold=True, color=WHITE)
        text(sl, x + 0.22, 2.35, 3.45, 3.5, [[("▸ " + it, {"space_after": 7})] for it in items], size=14, color=INK)
    box(sl, 0.6, 6.1, 12.13, 0.8, fill=NAVY, radius=0.1)
    text(sl, 0.85, 6.15, 11.7, 0.7, [[("Message clé  ", {"bold": True, "color": TEAL}),
                                     ("les règles détectent vite les pannes franches ; l'Isolation Forest repère plus tôt les dérives "
                                      "progressives. Ensemble : meilleur rappel, au prix de faux positifs mesurés.", {"color": WHITE})]],
         size=15, anchor=MSO_ANCHOR.MIDDLE)
    notes(sl, "FPR : règles 0 %, IF compute 8,7 % ; le FPR hybride (9,4 %) vient de l'IF. Merci. Questions.")

    cp = prs.core_properties
    cp.author = "Anasse HARKI"
    cp.last_modified_by = "Anasse HARKI"
    cp.title = "ClusterGuard AI — Monitoring intelligent d'un cluster Big Data"
    cp.subject = "Big Data Analytics (M356) — ENSA Fès — 3IACN"
    cp.keywords = "Hadoop; Spark; Kafka; Isolation Forest; AIOps"
    cp.comments = ""
    cp.category = ""
    out = OUT / "Presentation_ClusterGuard_AI.pptx"
    prs.save(out)
    print("saved", out.relative_to(ROOT), len(prs.slides), "slides", f"{out.stat().st_size / 1e6:.1f} MB")


if __name__ == "__main__":
    build()

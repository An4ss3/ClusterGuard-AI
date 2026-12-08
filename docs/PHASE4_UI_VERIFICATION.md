# ClusterGuard AI — Phase 4 Verification Record (dashboard, demo, Git remediation)

Date: 2026-12-08, 00:37–01:15 UTC. All figures come from commands run in that period. Evidence logs are in `data/evidence/` (not versioned).

## 1. Git privacy remediation (authorized local rewrite)

- **Before the rewrite:** no remote, nothing pushed. 4 commits on `main`, no tags or stashes.
- **Backup outside the repository:** `~/ClusterGuard-backups/clusterguard-prerewrite-20261208.bundle` (`git bundle verify`: okay;
  sha256 `41ae5a92…ecf65`), plus the list of old commit ids. The bundle is not a remote of the repository and cannot be pushed by `git push`.
- **No-reply address:** `202443320+An4ss3@users.noreply.github.com`. It was not guessed. It is the address used on 22 commits of the
  user's own repositories `An4ss3/MediTrust` and `An4ss3/TalentMatch-Portfolio` on this machine, and the GitHub API maps id
  202443320 to login `An4ss3`. Author and committer name: `An4ss3`.
- **Method:** `git filter-branch --env-filter` (author and committer name and e-mail; dates untouched) plus `--index-filter` on the
  Phase 2 commit, replacing the two affected documents with their already-sanitized versions. Messages and order are unchanged.

| Old | New | Message |
|-----|-----|---------|
| 5daa3f0 | 92151a7 | Phase 0: design docs, Docker Compose infrastructure, workloads and smoke test |
| 608188b | 7ec566c | Phase 1: collector, read-only Docker API proxy, … |
| 976ebea | e581123 | Phase 2: git publication audit, proxy without inspect endpoint, … |
| 9a79684 | 8f43ac9 | Audit: build search terms at runtime, remove author e-mail from docs |

- **Final source tree:** identical to the pre-rewrite tree (`HEAD^{tree}` = `dac15359…` before and after). Author and commit dates
  are identical (e.g. Phase 0 at 2026-12-06 22:41:35 +0000).
- **Cleanup:** `refs/original/*` deleted, reflog expired, `git gc --prune=now`. The old commit `976ebea` no longer exists in the repository.
  Refs: only `refs/heads/main`. The repository-local identity is set to the no-reply address.
- **Audit after the rewrite** (`scripts/publication_audit.ps1`): no remote; 4 commits; 0 unreachable objects; Gitleaks: no leaks; no
  `.env` value; no forbidden path; no object > 500 KB; no personal term (Gmail address, user name, home path, lab path); 20 templated
  URIs; **AUDIT: no findings**. The audit now also checks that every author and committer address is a GitHub no-reply address.

## 2. License

The ownership review supports MIT. The code and documents are original. The Hadoop XML files contain only standard configuration properties
from the course lab, which is credited in `NOTICE`. No third-party code, binary, image or dataset is in the repository.
`LICENSE` (MIT, "Copyright (c) 2026 An4ss3 (ClusterGuard AI)") and `NOTICE` (runtime components and their licenses) were added.
The remaining open point is to check with the instructor whether course rules restrict publishing coursework.

## 3. Experimental integrity

- The model (`models/if-v1`, sha256 `fdf55732…`), thresholds, rules v1.1, test-01 labels and `results/eval/test-01/metrics.json`
  are unchanged. The original exports in `data/experiments/` are still read-only.
- `scripts/episode_onset.py` replays test-01 with the frozen model and **asserts** that it reproduces the coverage delays of
  `metrics.json` before writing `results/eval/test-01/episodes_onset.json`. It still reproduces them after the Phase 4 detector change (§5).
- Two definitions of episode detection:

| Episode | Rules (coverage / post-onset) | IF (coverage / post-onset) | Hybrid (coverage / post-onset) |
|---------|------------------------------|-----------------------------|-------------------------------|
| kafka-lag 23:32:10 | 71 / 71 s | 51 / 51 s | 51 / 51 s |
| **cpu 23:38:19** | 72 / 72 s | **3 s / not detected** | **3 / 72 s** |
| datanode 23:45:21 | 4 / 4 s | 50 / 50 s | 4 / 4 s |
| kafka-lag 23:51:32 | 69 / 69 s | 59 / 59 s | 59 / 59 s |
| cpu 23:58:14 | 77 / 77 s | 57 / 57 s | 57 / 57 s |
| datanode 00:04:47 | 2 / 2 s | 53 / 53 s | 2 / 2 s |

Episodes detected: rules 6/6 under both definitions; **IF 6/6 coverage, 5/6 post-onset**; hybrid 6/6 under both, but the hybrid post-onset delay for CPU
episode 1 is 72 s (R4), not 3 s. Post-onset means the method's signal is based on data after the injection, and the method was not already
signalling on data from the 60 s before it.

## 4. Dashboard

- **Stack:** `dashboard/` (Streamlit 1.68, Plotly 7.2, pandas 3.1, pymongo). Container `cg-dashboard` (image 925 MB because of pyarrow
  and pandas), 384 MiB limit, 1 CPU, read-only filesystem, all capabilities dropped, non-root user. Network `clusterguard_net` only,
  host port `127.0.0.1:8501`, no Docker socket.
- **MongoDB access:** read-only user `cg_dash` (role `read` on `clusterguard`). Read was tested OK; `insertOne` was rejected with
  `Unauthorized`. The user is created by `infra/mongo/init-cg.sh` on new volumes, or by `scripts/create_dash_user.ps1` (idempotent,
  secrets passed through env and stdin).
- **Queries:** every query is bounded by a time range and a `limit`, using the existing indexes. Raw `metrics` are read for the last 30 s
  only, excluding `source=test` probes and future timestamps. Results are cached for 5–10 s (`max_entries` bounded).
- **Privacy:** Streamlit telemetry is off (`gatherUsageStats=false`), and the external-IP lookup at startup was removed (`serverAddress=localhost`).
  Error details are hidden; MongoDB errors show only the exception type.
- **Sections:** Overview, Infrastructure (HDFS & YARN / Spark / Kafka / Containers with filters), AI Detection, Incident Center and
  Experimental Evaluation.
  - Scores always carry the note "relative score, not a probability".
  - Deviating features are labelled as associations, not causes.
  - Missing measurements are shown as `n/a` or as gaps, never as 0.
  - Block I/O is explicitly marked as not reported by this Docker engine.
- **Modes:**
  - **LIVE** shows a green banner with the age of the last measurement. It turns amber when telemetry is stale or missing, and red when MongoDB is unreachable.
  - **REPLAY** shows an amber "historical recording test-01 … not live telemetry" banner. Its replay clock has a slider, a *Jump to injection* list and
    Play. Nothing after the replay clock is shown: values, detections and incidents are all filtered by time.
- **Replay artifacts** (versioned, sanitized): `results/replay/test-01.features.csv.gz` (52,312 rows, 198 series, 265 windows, values
  rounded, 462 KB; source hash in `test-01.replay.json`), plus the existing `results/eval/test-01/*` and `results/runs/test-01.injections.json`.

## 5. Validation (real browser: Microsoft Edge driven by Playwright, `scripts/ui_check.py`)

| Check | Result |
|-------|--------|
| All 5 sections × LIVE and REPLAY render | 10/10 PASS. 0 Streamlit exceptions; charts per page: Overview 3, Infrastructure 14, AI 4, Evaluation 5; load 4.6–5.9 s |
| No credential or local path in the rendered text | none found in any page (both `.env` passwords, Windows user name and home path searched) |
| Live updates | auto-refresh every 10 s; the freshness line showed "last measurement 0 s ago" |
| Live injected incident (demo DataNode stop 00:56:04 → 00:58:05) | Incident Center at +45 s: HDFS critical, `Rule-based`, fast rules R3 + EP, evidence 00:56:10, alert 00:56:13; Overview "Incident", datanode2 red. The NameNode still reported 2/2 live DataNodes at that moment, which is correct: it declares a DataNode dead after ≈ 61 s |
| Resolution | incident resolved 00:59:30 (85 s after restore), method `both`, cause `datanode_down (cg-datanode2, datanode2, namenode)`; shown green with duration 3 min 21 s |
| Stale telemetry (collector stopped 70 s, then 45 s) | amber banner "telemetry stale: last measurement 51 s ago"; status "Unknown"; cards `n/a`; charts end with no fabricated points |
| MongoDB unavailable (no URI) | red LIVE banner, live pages stop with a notice; Experimental Evaluation still works |
| Replay without the monitored cluster | host Streamlit on 127.0.0.1:8502 with no MongoDB URI: 5/5 REPLAY pages PASS (screenshots `docs/screenshots/replay_*.png` come from this run) |
| Memory over 40 page loads | dashboard 152 → 182 → 187 → 190 → 185 MiB (plateau); 196 MiB at the end, limit 384 MiB |
| pytest | **60 passed**: 12 new dashboard tests (logic, every page through Streamlit AppTest in REPLAY, degraded LIVE, replay never shows the future, wording) and 2 new detector tests |

**Bug found and fixed during validation.** `docker compose up` recreates a container under a temporary `<id>_<name>` name for a few
seconds. The collector reported that name as a stopped container, and the detector opened a `platform` incident that could never close.
Two fixes: the collector skips temporary names, and fast conditions now expire when their entity stops reporting (60 s). The stale
incident resolved after the fix. The frozen test-01 metrics are reproduced unchanged after the fix.

Screenshots: `docs/screenshots/{live,replay}_{overview,infra,ai,incidents,eval}.png`, 1600 px wide, 107–174 KB each, from a
headless browser. They contain no OS chrome; the rendered text was scanned for secrets and paths.

## 6. Resources

21 containers use 6,131 MiB in total (dashboard 196 MiB, detector 125 MiB). Windows had 2.36 GB free (commit 31.2 / 35.8 GB) at 01:12.
Playwright drives the already-installed Edge, so no browser was downloaded. No host setting or application was changed.

## 7. Limitations

- In live mode the detector also produces genuine false-alarm incidents during normal traffic (for example compute at 00:47:50 and 01:02:21).
  This is consistent with the measured compute FPR, and the dashboard shows them.
- The REPLAY export contains no per-window z-score explanations (the frozen `windows.csv` has none); the AI page says so.
- The dashboard image is large (925 MB disk) because of the Streamlit dependencies; its memory use stays under 200 MiB.
- Course rules on publishing coursework have not been checked yet (see `PUBLICATION_CHECKLIST.md`).

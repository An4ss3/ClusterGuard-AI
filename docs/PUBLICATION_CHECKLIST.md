# ClusterGuard AI — Publication Checklist

The repository is **local only**. Nothing has been pushed. Do not add a remote or publish until every item below is checked on the final commit.

## 1. Automated audit (run on the commit to be published)

```powershell
powershell -ExecutionPolicy Bypass -File scripts\publication_audit.ps1
# without Docker: $env:CG_GITLEAKS = "<path to gitleaks.exe>" first
```

The script is read-only and never prints secret values. It checks:

- no remote configured; the branches, tags, stashes and unreachable objects that would be pushed;
- Gitleaks v8.30.1 (container `ghcr.io/gitleaks/gitleaks:v8.30.1`) over **all reachable commits**, with `--redact`;
- the actual password values from the local `.env` against every commit;
- every path ever committed, which must exclude `.env`, `data/`, logs, checkpoints, `.venv`, caches, model binaries (`.joblib`, `.pkl`) and Parquet;
- that no object larger than 500 KB is in history;
- personal data and local paths (Windows user paths, user name, e-mail, lab paths), private-key headers, cloud tokens, private IP ranges;
- that every MongoDB URI is templated (no literal credentials).

Expected output: `AUDIT: no findings`.

## 2. Audit result, 2026-12-07 (commits `5daa3f0`, `608188b`)

| Check | Result |
|-------|--------|
| Remote / pushes | none; 1 branch (`main`), 0 tags, 0 stashes, 0 unreachable objects |
| Gitleaks, git history | no leaks in 2 commits |
| Gitleaks, working directory | 10 hits, all in files that were never committed: `.env` (2, the real local passwords, git-ignored) and `.venv/` (8, test fixtures inside third-party packages) |
| `.env` password values in history | not found |
| Forbidden paths in history | none (41 paths checked) |
| Local paths, user name, e-mail, keys, private IPs in file contents | none |
| MongoDB URIs | 8 occurrences, all templated (`${...}`, `{ENV[...]}`, `<pwd>`) |
| Commit author metadata | the author's personal e-mail address (not repeated here) on both commits (see §3) |

No secret was found, so no credential rotation or history rewrite is required.

## 2b. History rewrite, 2026-12-08 (authorized by the owner)

Author and committer metadata set to `An4ss3 <202443320+An4ss3@users.noreply.github.com>` (verified: same address on the owner's other
local repositories, and the GitHub API maps id 202443320 to `An4ss3`). Personal data removed from all historical versions of the two affected
documents. Dates, messages and order are kept, and the final tree is identical. Mapping: 5daa3f0→92151a7, 608188b→7ec566c, 976ebea→e581123,
9a79684→8f43ac9. Backup bundle: `~/ClusterGuard-backups/` (outside the repository, never a remote). Audit after the rewrite: **no findings**.

## 2c. Audit before the public release, 2026-12-10 (HEAD `301839f` + uncommitted publication files)

Gitleaks 8.30.1 official Windows binary (SHA-256 checked against the release checksums), used through `CG_GITLEAKS`
because Docker Desktop was stopped.

| Check | Result |
|-------|--------|
| Remote / pushes | none; 1 branch (`main`), 6 commits, 0 tags, 0 stashes, 0 unreachable objects |
| Gitleaks, git history (`--log-opts=--all`) | **no leaks in 6 commits** |
| Gitleaks, the 131 files to publish (tracked + new, non-ignored) | **no leaks** |
| Gitleaks, whole working directory | 29 hits, none publishable: `.env` (3, real local passwords, git-ignored), `.venv/` (26, third-party package fixtures) |
| `.env` password values | absent from every commit and from the 131 files to publish |
| Forbidden paths in history | none (121 paths) |
| Windows user paths, e-mail, tokens, keys, private IPs | none in history or in the files to publish |
| MongoDB URIs | 34 occurrences, all templated |
| Commit metadata | 1 identity, GitHub no-reply address |
| Accepted findings | (a) the author's surname equals the local Windows user name, so the audit flags the author credit in `scripts/build_presentation.py`, the PDF metadata and `README.md`. It is a deliberate credit, not a path. (b) `presentation/*.pdf` (521 KB) and `*.pptx` (758 KB) exceed the 500 KB guideline; both are far below GitHub limits |
| Image metadata | dashboard PNGs have no text chunks; Matplotlib PNGs carry only `Software: Matplotlib`; the PPTX/PDF carry the author name, title and subject, no local path |

No secret was found in history, so no credential rotation or history rewrite is required.

## 3. Decisions to take before publishing (manual)

1. ~~**Author e-mail.**~~ Done (§2b). Both commits carry a personal Gmail address. If it should not be public, set a GitHub no-reply address for future commits (`git config user.email <id>+<user>@users.noreply.github.com`). Changing the two existing commits requires a history rewrite. That is reversible on a local clone, but it changes the hashes and needs your explicit approval.
2. ~~**Project license.**~~ MIT added (`LICENSE`), third-party notices in `NOTICE`. Still to check: whether course rules restrict publishing coursework.
3. **Reused lab material.** `infra/hadoop/*.xml` derive from the TP-Hadoop lab configuration: the standard Apache Hadoop properties `fs.defaultFS`, `dfs.replication`, the MapReduce/YARN classpath settings and the env whitelist. No code or data from TP-Spark or TP-classification is included. The Kafka listener settings follow the pattern of the TP-classification compose file. Check with the instructor whether the lab statements, which are not included, impose redistribution conditions. Credit the lab in the README in any case.
4. **Academic documents.** The report and slides are not in this repository. Keep it that way unless the school allows publishing them.

## 4. Third-party components

| Component | Version | License | How it is used |
|-----------|---------|---------|----------------|
| apache/hadoop image | 3.4.3 | Apache-2.0 | pulled at runtime, not redistributed |
| apache/spark image (+ spark-sql-kafka connector) | 3.5.5 | Apache-2.0 | pulled at runtime |
| confluentinc/cp-kafka, cp-zookeeper | 7.5.0 | Apache-2.0 (Kafka, ZooKeeper); image terms by Confluent | pulled at runtime |
| mongo | 8 | SSPL v1 (server) | pulled at runtime, not modified or offered as a service |
| haproxy | 2.8-alpine | GPL-2.0 | pulled at runtime, config only |
| python:3.11-slim | 3.11 | PSF + Debian packages | base image of `clusterguard/app` |
| kafka-python 3.0.13, pymongo 4.20.2, requests 2.34.2 | | Apache-2.0 | pip |
| scikit-learn 1.9.1, numpy 2.4.6, scipy, joblib 1.6.0, threadpoolctl | | BSD-3-Clause (numpy: BSD-3-Clause and bundled permissive licenses) | pip |
| matplotlib 3.11.2 | | PSF-based matplotlib license | pip, host-side plots only |
| pytest 9.2.0 | | MIT | tests |
| Gitleaks | 8.30.1 | MIT | audit tool, container |

The repository contains only configuration and original code; no image or binary is redistributed. Regenerate the Python list with `python scripts/license_report.py`.

## 5. Final steps (only after approval)

- [ ] `scripts\publication_audit.ps1` reports no findings on the final commit
- [ ] decisions in §3 taken (remaining: course publication rules)
- [ ] `docs/screenshots/*.png` re-checked visually for personal data (current set: dashboard content only, scanned for secrets and paths)
- [ ] delete the local backup bundle in `~/ClusterGuard-backups/` once the published history is confirmed (it contains the old metadata)
- [ ] `git status` clean, `.env` absent from `git ls-files`
- [ ] README credits the course labs and lists the requirements
- [ ] create the remote as **private** first, push, inspect the remote file list in the web UI, then decide on visibility

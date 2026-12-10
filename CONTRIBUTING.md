# Contributing to ClusterGuard AI

ClusterGuard AI is a completed project. Its published results are frozen: they come from the `if-v1` model and the
`train-01`, `calib-03` and `test-01` runs. Issues and pull requests are welcome, under the rules below.

## Ground rules

- **Do not change frozen results.** `results/`, `models/if-v1/manifest.json` and the rule parameters in `app/cg/rules.py`
  (`rules-v1.1`) describe the published evaluation. A change to the model, the features, the thresholds or the rules needs a
  new model version (for example `if-v2`) and a new test run (for example `test-02`). Report both runs side by side.
- **Never commit secrets.** `.env` is git-ignored. Use only the placeholders in `.env.example` in code, docs and tests.
- **Keep the injector safe.** New scenarios go through `scripts/inject.py`. They need an allow-listed target, a hard duration
  cap and an automatic restoration.

## Development setup

See [Getting Started](README.md#getting-started). The unit tests need no Docker:

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements-dev.txt
.\.venv\Scripts\python -m pytest -q tests
```

Changes to the pipeline should also pass `scripts\smoke_phase1.ps1`, with the stack running.

## Pull requests

- Keep one topic per pull request and describe how you tested it. Paste the command output (pytest, smoke test).
- Follow the existing style. Python 3.11 compatible code in `app/` (container), Python 3.8 compatible code in `streaming/`
  (stock Spark image), small functions, no new dependency without a reason.
- Add or update tests in `tests/` for behaviour changes.

## Reporting a security issue

Do not open a public issue for a vulnerability or an exposed secret. Use GitHub private vulnerability reporting instead:
**Security** tab → **Report a vulnerability**.

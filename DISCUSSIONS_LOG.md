# Discussions log

## 2026-12-29 — Fix failing pytest CI on PR 274
**Prompt:** Why does CI fail on PR 274, and how to fix it in a separate PR against main?
**Actions:**
- Found that `ubuntu-latest` moved to 26.04, where `setup-python` lacks Python 3.8/3.9.
- Branch `fix_ci_runner`: Python matrix 3.10-3.14, `fail-fast: false`, actions bumped (setup-python v6, checkout v5, codecov v5).
- `setup.cfg`: `python_requires >=3.10` and classifiers updated.
- Kept `ubuntu-latest` (user decision); no `run_checks.sh` created (user decision).
- Ran the test suite locally on Python 3.12 and 3.14 (56 passed).
**Outcome:** Committed locally; push and PR must be done by the user (no GitHub access here).

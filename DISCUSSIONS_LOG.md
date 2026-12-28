# Discussions log

## 2026-12-28 — Dev environment, checks, MMD version, solrindexer
**Prompt:** Create environment.yml, run_checks.sh, a dummy config to run the API, test against the
MMD version in the Dockerfile, and check solrindexer versions.
**Actions:**
- Added `environment.yml`, `run_checks.sh`, `run_dummy.sh`, `dummy_config.yaml`.
- Added `tests/fetch_mmd.sh` (MMD version read from the Dockerfile); untracked old MMD copies
  in `tests/files/mmd`; removed the empty root `parent-uuid-list.xml`.
- Regenerated `tests/files/reference/pycsw_dist_translated.xml` for MMD v3.5.2 (accepted by user).
- Bumped solrindexer to v2.3.0; v4.0.4 is incompatible (see `INVESTIGATION.md`).
**Outcome:** Tests pass; codespell, ruff, pylint and complexipy have pre-existing findings.

# Investigation log

## CURRENT STATUS AND NEXT STEPS

**Status (2026-12-28)**
- `environment.yml` (env `dmci`), `run_checks.sh`, `run_dummy.sh` and
  `dummy_config.yaml` added; a fresh env gives the same
  `./run_checks.sh` summary as the original one.
- Latest `./run_checks.sh`: PASS py_compile, codespell, flake8, mypy,
  complexipy, mmd_fetch, pytest, shellcheck. FAIL pylint
  (uncommitted work; fixes for findings listed in `DISCUSSIONS_LOG.md`).
  - ruff now PASS (solr_dist excepts narrowed via `SOLR_ERRORS`,
    `pysolr` added to `setup.cfg`/`requirements.txt`).
  - pylint 9.99/10. Remaining: R0902 on `Config` (19 attributes).
    `Config` is now a dataclass; `Worker` groups distributor arguments
    in `_dist_args`; `CheckMMD` keeps its vocabularies in `_vocabs`.
    Import cycles removed: `api_main` moved to
    `dmci/main.py`, `get_metadata_id` moved to
    `dmci/tools/metadata_id.py`; `Distributor.run` is shared and
    subclasses implement `_command_handlers`.
  - Renamed to snake_case: `read_config`, `config_file`,
    `metadata_uuid`, `_format_msg_return`; `namespace`,
    `file_metadata_id`, `get_metadata_id` made public in Worker.
- `run_checks.sh` codespell skips `tests/files` (fixtures, vendored MMD).
- MMD version is read from `ARG MMD_VERSION` in the `Dockerfile`;
  `tests/fetch_mmd.sh` fetches it for tests and `run_dummy.sh`.
- solrindexer pinned to `v2.3.0` (was `v2.2.3`; all 56 tests pass).
  Note: upstream tags v2.1.0-v2.2.3 report `__version__ = "2.1.0"`.

**Update (2026-12-30)**
- Issue 208 done on branch `208-timestamp-rejected-files` (from `main`,
  uncommitted): reject reason files start with a UTC timestamp.
- Latest `./run_checks.sh`: all PASS except pylint
  `dmci/config.py:33` R0902 (accepted). 56 tests pass.
- `dmci` env had solrindexer 4.0.4; reinstalled pinned v2.3.0.

**Next steps**
1. Done: commits moved to local branch `ai_review` (3 commits
   ahead of `origin/main`; local `main` reset to `origin/main`).
   Not pushed yet; push with `git push -u origin ai_review`.
2. Accepted (user decision): `Config` R0902 stays; flat config API
   kept. Revisit only if the config is restructured.
3. Future task: migrate `dmci/distributors/solr_dist.py` to
   solrindexer v4 (tested v4.0.4).
   - v4 removed `solrindexer.indexdata` (`IndexMMD`, `MMD4SolR`);
     it now has `solrindexer.indexer.BulkIndexer` and a rewritten
     `solrindexer.mmd.MMD4SolR`.
   - dmci uses `IndexMMD.get_dataset`, `update_parent`, delete and
     commit calls; find their v4 equivalents (or reimplement).
   - Update `tests/test_dist/test_solr_dist.py`, then bump the pin in
     `setup.cfg` and `requirements.txt`.
4. Future task: migrate mmd to v4.0

**Open questions**
- Is v4 behaviour (e.g. parent handling, always_commit) acceptable
  for dmci's insert/update/delete semantics?

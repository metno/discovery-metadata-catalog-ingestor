# Investigation log

## CURRENT STATUS AND NEXT STEPS

**Status (2026-12-28)**
- `environment.yml` (env `dmci`), `run_checks.sh`, `run_dummy.sh` and
  `dummy_config.yaml` added; a fresh env gives the same
  `./run_checks.sh` summary as the original one.
- Latest `./run_checks.sh`: PASS py_compile, flake8, mypy, mmd_fetch,
  pytest, shellcheck. FAIL codespell, ruff, pylint, complexipy, all
  pre-existing findings (e.g. complexity: `App.__init__` 34,
  `Worker.validate` 26, `Distributor.__init__` 25).
- MMD version is read from `ARG MMD_VERSION` in the `Dockerfile`;
  `tests/fetch_mmd.sh` fetches it for tests and `run_dummy.sh`.
- solrindexer pinned to `v2.3.0` (was `v2.2.3`; all 56 tests pass).
  Note: upstream tags v2.1.0-v2.2.3 report `__version__ = "2.1.0"`.

**Next steps**
1. Future task: migrate `dmci/distributors/solr_dist.py` to
   solrindexer v4 (tested v4.0.4).
   - v4 removed `solrindexer.indexdata` (`IndexMMD`, `MMD4SolR`);
     it now has `solrindexer.indexer.BulkIndexer` and a rewritten
     `solrindexer.mmd.MMD4SolR`.
   - dmci uses `IndexMMD.get_dataset`, `update_parent`, delete and
     commit calls; find their v4 equivalents (or reimplement).
   - Update `tests/test_dist/test_solr_dist.py`, then bump the pin in
     `setup.cfg` and `requirements.txt`.
2. Decide how to handle the pre-existing check findings.

**Open questions**
- Is v4 behaviour (e.g. parent handling, always_commit) acceptable
  for dmci's insert/update/delete semantics?

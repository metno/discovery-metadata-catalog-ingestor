# Investigation log

## CURRENT STATUS AND NEXT STEPS

**Status (2026-12-29)**
- Migrated DMCI to solrindexer v4.0.4 (uncommitted on `375fcf8`).
  Both dependency pins and the local `dmci` environment are updated.
- Correction: v4 removed the `indexdata` module, not the single-record
  API. Both `IndexMMD` and `MMD4SolR` are exported by `solrindexer`
  and defined in `solrindexer/mmd.py` (upstream `1b21bfa`).
- Verified with the repository's child and parent XML fixtures and
  mocked Solr transport, not a live core. `update_parent` with
  `fail_on_missing=True` failed after just a GET for a missing parent.
  For an unflagged parent, the atomic `isParent` update preceded the
  child add. Neither write requested a commit. With `always_commit=False`,
  `delete` sent a separate commit only when `commit=True`.
- The initial probe mocked feature enrichment. The regression tests
  instead mock the remote OPeNDAP call and exposed a v4.0.4 issue:
  `index_record` passes a tuple to pysolr. DMCI now unpacks
  `process_feature_type` itself and disables the duplicate lookup.
- Verified against a real Solr core: `./run_solr_local.sh` runs Solr
  9.11.0 (Lucene 9.12.3) with the `metsis-solr-configset` v4.0.0
  schema (`mmd-v4.0`, no catch-all field). The optional
  `tests/test_dist/test_solr_integration.py` passed with rootless
  Podman (default) and with Docker (`CONTAINER_RUNTIME=docker`); the
  MMD v3.5.2 fixtures were accepted by that schema.
- `environment.yml` (env `dmci`), `run_checks.sh`, `run_dummy.sh` and
  `dummy_config.yaml` added; a fresh env gives the same
  `./run_checks.sh` summary as the original one.
- Latest `./run_checks.sh` (v4.0.4): PASS py_compile, codespell,
  ruff, flake8, mypy, complexipy, mmd_fetch, pytest (64 passed,
  1 skipped: the integration test), shellcheck.
  FAIL pylint: `dmci/config.py:33` R0902 (accepted, flat config API).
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

**Next steps**
1. Close issue #205 (update container to latest MMD) by migrating MMD
   to v4.0 (tagged upstream 2026-06-19). The Dockerfile still pins
   v3.5.2 (`cbee72f`, 2024-05-31). Findings against the v4.0 XSD:
   - 6 of the 7 fixtures valid today become invalid, all on
     `keywords/@vocabulary` (now an enum: `GCMD` -> `GCMDSK`,
     `Norwegian thematic categories` -> `NORTHEMES`).
   - `CheckMMD.check_cf` looks for the v3 vocabulary name
     `Climate and Forecast Standard Names` (v4: `CFSTDN`).
   - `mmd.xsd`, `xml.xsd` and `xslt/mmd-to-geonorge.xsl` keep their
     paths; DIF schemas moved to subfolders.
   Then update fixtures and reference files, run checks, `run_dummy.sh`
   and the Solr integration test, and document the update process.

**Open questions**
- After the MMD v4.0 bump, should DMCI reject MMD v3 records, or
  convert them on ingest (MMD ships `xslt/mmdv3-to-mmdv4.xsl`)?
- Do any downstream consumers rely on the old `dataset_type` labels?
  The configset v4.0.0 schema has no such field (v3.5.3-solr9 had).
- Does production run Solr 9.11.0? The configset only requires
  `solr:9` (floating tag) and luceneMatchVersion 9.12.

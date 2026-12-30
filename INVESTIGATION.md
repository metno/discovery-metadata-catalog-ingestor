# Investigation log

## CURRENT STATUS AND NEXT STEPS

**Status (2026-12-30)**
- Committed `3846228` on branch `mmd_v4` (not pushed): DMCI uses
  solrindexer v4.0.4 (`IndexMMD`/`MMD4SolR` from `solrindexer`). DMCI
  unpacks `process_feature_type` itself because v4.0.4 `index_record`
  passes a tuple to pysolr. Missing parents still block children.
  Optional local Solr integration test: `run_solr_local.sh`,
  `tests/solr/Dockerfile`, `tests/test_dist/test_solr_integration.py`.
- Committed on `mmd_v4` after `3846228` as "Update container to MMD
  v4.0 and convert MMD v3 records" (not pushed); closes #205
  (container on latest MMD):
  - `Dockerfile` `MMD_VERSION=v4.0`, which also installs `thesauri/`.
    `tests/fetch_mmd.sh` mirrors the container layout
    (`tests/files/mmd/{xsd,xslt,thesauri}`).
  - New required config `dmci.mmd_v3_to_v4_xsl_path`. `App` converts
    records that fail the configured schema with
    `mmdv3-to-mmdv4.xsl`. It keeps the result only if the schema
    accepts it, then appends a warning line to "Everything is OK" and
    logs a warning. The job file holds the converted record; rejected
    copies keep the original. Legacy vocabulary names are rejected.
  - `Worker._add_landing_page` rewritten with lxml. The old byte
    regex only matched records containing `"\n</mmd:mmd>\n"`: no
    final newline, CRLF, compact output or another prefix gave no
    landing page and no error; "Dataset landing page" in free text
    crashed `validate`; an old URL with `?` or `(` was not replaced.
    py-mmd-tools `nc_to_mmd` (`5be6dc4`) writes MMD without the final
    newline (Jinja drops it). The record is now re-serialized (UTF-8,
    XML declaration); tests compare canonical XML.
  - `Dockerfile` declares `VOLUME /rejected`: the default
    `rejected_jobs_path: rejected` (since `1450b17`) had no folder, so
    the default config could not start.
  - `run_solr_local.sh stop` now also removes the anonymous
    `/var/solr` volume (`rm --volumes`); each run leaked one before.
  - `_distribute_job` was split from `_insert_update_method_post`
    (pylint R0914 after the change).
  - `container/config.yaml` was invalid YAML (`env_string` indent);
    fixed. `container/README.md` now shows the real default config.
  - Fixtures: `GCMD` -> `GCMDSK`, `Norwegian thematic categories` ->
    `NORTHEMES`; new `passing_mmdv3.xml` (has `mmd:fax`);
    `failing.xml` kept as the legacy-name case. The pycsw reference
    was regenerated: v4.0 `mmd-to-geonorge.xsl` writes the GCMDSK and
    NORTHEMES thesaurus titles as `gmx:Anchor` with a publication date.
  - Docs: `DOCUMENTATION.md` "MMD version", "MMD v3 records",
    "Updating MMD"; README config and requirements.
- Verified: `run_dummy.sh` smoke test (v4 200 OK; v3 with fax 200 +
  warning, archived copy converted with landing page; legacy names
  400); a record without a final newline gets its landing page.
  Solr integration test passed (Podman, Solr 9.11.0, configset
  v4.0.0). The Podman-built DMCI image starts with its default config
  (no extra mounts), and `/v1/validate` with `mmd_strict.xsd` gave
  the same three results.
- Issue #199: local branch `199-solr-dist-tests-v4` from `mmd_v4`;
  uncommitted changes are limited to `dmci/distributors/solr_dist.py`,
  `tests/test_dist/test_solr_dist.py`, `DOCUMENTATION.md`,
  `DISCUSSIONS_LOG.md` and this file. The earlier main-branch test patch
  is saved in the Copilot session files and was not applied here.
- `SolRDist` now catches the `SystemExit` from solrindexer v4.0.4's
  failed `IndexMMD` ping and returns a failed-job result. Regression
  tests exercise the real `IndexMMD` constructor with a failed Solr ping
  for INSERT and DELETE. Mock tests now check command routing and Solr
  method arguments, order and non-calls; `fake_index` uses
  `spec_set=IndexMMD`.
- Issue #199 verification: the distributor tests, including the real
  Solr integration test, pass (37 passed) with Solr 9.11.0 and configset
  v4.0.0; the temporary container was stopped and removed.
- Latest `./run_checks.sh`: PASS py_compile, codespell, ruff, flake8,
  mypy, complexipy, mmd_fetch, pytest (76 passed, 1 skipped: opt-in
  integration test), shellcheck. FAIL pylint only:
  `dmci/config.py:33` R0902 (pre-existing/accepted; 20 attributes).
  No findings in changed code.

**Update (2026-12-30)**
- Issue 208 done on branch `208-timestamp-rejected-files` (from `main`,
  uncommitted): reject reason files start with a UTC timestamp.
- Latest `./run_checks.sh`: all PASS except pylint
  `dmci/config.py:33` R0902 (accepted). 56 tests pass.
- `dmci` env had solrindexer 4.0.4; reinstalled pinned v2.3.0.

**Next steps**
1. Review and commit the uncommitted #199 changes on
   `199-solr-dist-tests-v4` if desired; do not push without approval.
2. Push `mmd_v4` and open the PR against `main` (user runs the
   commands). The PR contains `375fcf8`, `3846228`, `d143d14`, a
   test commit for the conversion-error path (`982a91c`) and a notes
   commit (deployment steps). Line coverage of `dmci`:
   1090 of 1091 statements; only `dmci/api/worker.py:163`
   (pre-existing) is not covered.
3. Deployment (`~/dev/s-enda`, gitlab.met.no/tjenester/s-enda):
   - Committed `964bb2cf` on branch `dmci-mmd-v3-to-v4-xsl-path`
     (from `dev` `f75e085f`, not pushed): `mmd_v3_to_v4_xsl_path`
     added to the DMCI configs (`base/`, `environment/dev/`,
     `environment/staging/` `config-dmci/config.yaml`; production
     uses `base/`). Safe before the image bump: `v0.2.21` ignores
     unknown keys. Merge into `dev` before bumping the DMCI tag.
   - All environments take `container-dmci` from
     `base/kustomization.yaml` (`v0.2.21`). For #205 "check it works
     in development", add a dev-only `images:` override in
     `environment/dev/kustomization.yaml`, ingest a v4 and a v3
     record and check both get a landing page; then bump the base tag.
   - Check which schema the Solr image `container-solr-jts:b5c71701`
     installs (not a `metsis-solr-configset` commit); the new DMCI is
     tested only with configset `v4.0.0`.
4. catalog-rebuilder (`v2.1.3`, pins `dmci@v0.2.21`, MMD v3.5.2): when
   it moves to the new DMCI it needs the key in its three configs,
   MMD v4.0 with `thesauri/` in its image, and code changes for the
   renames (`readConfig`/`configFile` -> `read_config`/`config_file`).
   It shares the Solr core with DMCI.

**Open questions**
- All s-enda DMCI configs set `missing_parent_fail: False`, so a
  missing parent does not block a child there (a failed lookup or
  parent update still does). Should deployments block, as decided for
  the DMCI default?
- `CheckMMD.check_cf` (user: leave unchanged for now). It looks for
  the legacy name, so it never checks `CFSTDN` keywords. Switching only
  the name would reject the official MMD v4.0 example: it treats
  `resource` and `separator` as CF names, and allows one CF name per
  record (no MMD rule). Options: count only `keyword` children and
  keep the one-name rule, or allow several names, each checked.
- Do any downstream consumers rely on the old `dataset_type` labels?
  The configset v4.0.0 schema has no such field (v3.5.3-solr9 had).
- Does production run Solr 9.11.0? The configset only requires
  `solr:9` (floating tag) and luceneMatchVersion 9.12.

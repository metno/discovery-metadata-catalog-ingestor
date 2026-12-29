# DMCI development

If the `dmci` environment does not exist, create it with
`mamba env create -f environment.yml`. Activate it with `mamba activate dmci`.
After changing dependency pins, run `python -m pip install .` in that environment.
Run `./run_checks.sh` from the repository root.

## Solr distribution

DMCI uses the single-record API in solrindexer v4.0.4. It checks the Solr ID
before writing: insert rejects duplicates, while update can replace a record
or add a missing one.

- `solr.missing_parent_fail` defaults to `true`. Index parents first. DMCI checks
  the parent before writing a child and sets `isParent` on the parent if needed.
  Setting this option to `false` permits a missing parent, but a failed lookup
  or failed parent update still blocks the child.
- `solr.commit_on_delete` defaults to `false`. Only a successful delete with
  this option enabled requests an explicit commit. Solr's own automatic commit
  policy still applies.

For OPeNDAP records, DMCI unpacks the document and error returned by
`process_feature_type` before calling `index_record`. The v4.0.4 single-record
path otherwise passes both values to pysolr as one document. If the lookup
fails, DMCI logs a warning and indexes the record without enrichment.

## Local Solr integration test

`tests/test_dist/test_solr_integration.py` inserts, updates and deletes a
parent/child pair through `SolRDist` in a real Solr core, and reads the
stored documents back. It is skipped unless `DMCI_SOLR_TEST_URL` is set,
so `./run_checks.sh` skips it. The test uses fresh UUIDs, mocks the
OPeNDAP feature-type lookup and deletes its records afterwards.

Prerequisites (Ubuntu 24.04):

- A checkout of `metno/metsis-solr-configset` (private) at the tag that
  production uses (tested: `v4.0.0`), by default next to this repository.
  Set `SOLR_CONFIGSET_DIR` if it is elsewhere.
- Rootless Podman (default):
  ```bash
  sudo apt-get install -y podman uidmap slirp4netns
  podman system migrate
  ```
  or Docker, used with `CONTAINER_RUNTIME=docker`. Membership of the
  `docker` group is root-equivalent:
  ```bash
  sudo apt-get install -y docker.io docker-buildx
  sudo usermod -aG docker "$USER"   # then log in again
  ```

Run:

```bash
./run_solr_local.sh start   # fresh core "adc" on 127.0.0.1:8983
DMCI_SOLR_TEST_URL=http://127.0.0.1:8983/solr/adc \
    pytest -v tests/test_dist/test_solr_integration.py
./run_solr_local.sh stop
```

`tests/solr/Dockerfile` pins Solr (`SOLR_VERSION`, default 9.11.0) and
adds the SHA-checked JTS jar that the schema needs, as the configset's
own Dockerfile does. The configset `conf/` and `models/` folders are
mounted read-only, and nothing is persisted between runs.

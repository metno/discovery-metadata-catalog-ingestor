# DMCI development

If the `dmci` environment does not exist, create it with
`mamba env create -f environment.yml`. Activate it with `mamba activate dmci`.
After changing dependency pins, run `python -m pip install .` in that environment.
Run `./run_checks.sh` from the repository root.

## MMD version

DMCI uses the MMD release set by `ARG MMD_VERSION` in the `Dockerfile`
(currently `v4.0`). The container installs its `xsd/`, `xslt/` and
`thesauri/` folders under `/usr/share/mmd`. `tests/fetch_mmd.sh` installs
the same layout in `tests/files/mmd` for the tests and `run_dummy.sh`.
The layout matters: `xslt/mmdv3-to-mmdv4.xsl` reads
`../thesauri/mmd-vocabulary.xml`.

## MMD v3 records

MMD records carry no version number. Insert, update and validate
requests therefore handle a record as follows:

1. If the configured schema (`dmci.mmd_xsd_path`) accepts the record, it
   is processed unchanged.
2. Otherwise DMCI converts it with `dmci.mmd_v3_to_v4_xsl_path` (MMD's
   `xslt/mmdv3-to-mmdv4.xsl`). If the schema accepts the result, DMCI
   processes and distributes the converted record. The response is
   `Everything is OK` followed by a warning line, and the log has a
   warning with the metadata identifier.
3. Otherwise DMCI rejects the original record with its own schema
   errors. The rejected copy in `rejected_jobs_path` is the record as
   sent.

The converter is not applied to valid MMD v4 records because it is not
idempotent: every run adds a `last_metadata_update` entry ("Changed
version of metadata standard to MMD v4"). It drops elements that it does
not map, for example `mmd:fax`. It does not rename the legacy keyword
vocabularies (`GCMD`, `Norwegian thematic categories`, `Climate and
Forecast Standard Names`), so records using them are rejected. The
MMD v3.5.2 `mmd_strict.xsd` that production uses already rejected them.

`CheckMMD.check_cf` still looks for the legacy CF vocabulary name, so it
does not check `CFSTDN` keywords. See the open question in
`INVESTIGATION.md`.

## Dataset landing page

After validation, DMCI sets the record's landing page to
`{catalog_url}/dataset/{uuid}` in the `related_information` block of type
`Dataset landing page`. An existing block is rebuilt with an empty
description; otherwise a block is appended, using the record's namespace
prefix and indentation. The record is parsed and re-serialized with lxml,
so the archived and distributed bytes can differ in form from the request
but not in content. For example, `<x></x>` becomes `<x/>`, and the output
is UTF-8 with an XML declaration.

## Updating MMD

1. Tag the release in `metno/mmd`.
2. Set `ARG MMD_VERSION` in the `Dockerfile` to the tag. The tests and
   `run_dummy.sh` read the same value through `tests/fetch_mmd.sh`.
3. Run `./run_checks.sh`. Update fixtures in `tests/files/api` that the
   new schema rejects. If `mmd-to-geonorge.xsl` changed, regenerate
   `tests/files/reference/pycsw_dist_translated.xml` and review the diff.
4. Check that the Solr configset tag used in production supports the new
   MMD version, and that solrindexer does too. Run the local Solr
   integration test below against that configset.
5. Build the container and try the validate endpoint:
   ```bash
   podman build -t localhost/dmci:test .
   podman run -d --name dmci-test -p 127.0.0.1:8000:8000 localhost/dmci:test
   curl -s --data-binary @tests/files/api/passing.xml \
       http://127.0.0.1:8000/v1/validate          # Everything is OK
   curl -s --data-binary @tests/files/api/passing_mmdv3.xml \
       http://127.0.0.1:8000/v1/validate          # OK + warning
   podman rm -f -v dmci-test && podman rmi localhost/dmci:test
   ```
6. Deploy to the development environment and check ingestion there.

## Solr distribution

DMCI uses the single-record API in solrindexer v4.0.4. It checks the Solr ID
before writing: insert rejects duplicates, while update can replace a record
or add a missing one.

- If `IndexMMD` exits during initialization because Solr cannot be reached,
  `SolRDist` returns a failed-job result instead of allowing `SystemExit` to
  terminate the worker.
- `solr.missing_parent_fail` defaults to `true`. Index parents first. DMCI checks
  the parent before writing a child and sets `isParent` on the parent if needed.
  Setting this option to `false` permits a missing parent, but a failed lookup
  or failed parent update still blocks the child.
- `solr.commit_on_delete` defaults to `false`. Only a successful delete with
  this option enabled requests an explicit commit. Solr's own automatic commit
  policy still applies.

For OPeNDAP records, DMCI uses solrindexer's eligibility check to skip
feature-type lookups when an OGC WMS endpoint or a grid spatial representation
is present. Eligible records are passed to `process_feature_type`, and DMCI
unpacks the document and error before calling `index_record`. The v4.0.4
single-record path otherwise passes both values to pysolr as one document. If
the lookup fails, DMCI logs a warning and indexes the record without enrichment.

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

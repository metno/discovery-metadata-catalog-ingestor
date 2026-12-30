# Discovery Metadata Catalog Ingestor

[![flake8](https://github.com/metno/discovery-metadata-catalog-ingestor/actions/workflows/syntax.yml/badge.svg?branch=main)](https://github.com/metno/discovery-metadata-catalog-ingestor/actions/workflows/syntax.yml)
[![pytest](https://github.com/metno/discovery-metadata-catalog-ingestor/actions/workflows/pytest.yml/badge.svg?branch=main)](https://github.com/metno/discovery-metadata-catalog-ingestor/actions/workflows/pytest.yml)
[![codecov](https://codecov.io/gh/metno/discovery-metadata-catalog-ingestor/branch/main/graph/badge.svg?token=xSG9Sg0jQ0)](https://codecov.io/gh/metno/discovery-metadata-catalog-ingestor)

## Dependencies

For the main packages:

| Package      | PyPi                   | Ubuntu/Debian      | Source                                |
| ------------ | ---------------------- | ------------------ | ------------------------------------- |
| requests     | `pip install requests` | `python3-requests` | https://github.com/psf/requests       |
| pyyaml       | `pip install pyyaml`   | `python3-yaml`     | https://github.com/yaml/pyyaml        |
| flask        | `pip install flask`    | `python3-flask`    | https://github.com/pallets/flask      |
| lxml         | `pip install lxml`     | `python3-lxml`     | https://github.com/lxml/lxml          |

The requirements include [metvocab](https://github.com/metno/met-vocab-tools)
and [solrindexer v4.0.4](https://github.com/metno/solr-indexer/tree/v4.0.4).

The requirements can also be installed with:
```bash
pip install -r requirements.txt
```

The `xslt/mmd-to-geonorge.xsl`, `xsd/mmd_strict.xsd` and `xslt/mmdv3-to-mmdv4.xsl` files are needed from [github.com/metno/mmd](https://github.com/metno/mmd) (v4.0 or later), and should be set as the values of the `mmd_xsl_path`, `mmd_xsd_path` and `mmd_v3_to_v4_xsl_path` config variables. Keep the MMD folder layout: `mmdv3-to-mmdv4.xsl` reads `../thesauri/mmd-vocabulary.xml`. Records that are not valid MMD v4 are converted from MMD v3 when possible, see `DOCUMENTATION.md`.

## Development Environment

```bash
mamba env create -f environment.yml   # env "dmci", installs the package with pip install .
mamba activate dmci
./run_checks.sh                       # py_compile, codespell, ruff, pylint, flake8, mypy,
                                      # complexipy, pytest and shellcheck
./run_dummy.sh                        # start the API with dummy_config.yaml (file distributor)
./run_solr_local.sh start             # local Solr for the optional integration test,
                                      # see DOCUMENTATION.md
```

The tests use the MMD schema and XSLT files from the MMD version set by `ARG MMD_VERSION` in the
`Dockerfile`. They are fetched into `tests/files/mmd` by `tests/fetch_mmd.sh`, which `run_checks.sh`
and `run_dummy.sh` call automatically. To update MMD, follow "Updating MMD" in `DOCUMENTATION.md`.

## Environment Variables

The package reads the following environment variables.

* `DMCI_CONFIG` should point to the config file, in yaml format.
* `DMCI_LOGFILE` can be set to enable logging to file.
* `DMCI_LOGLEVEL` can be set to change log level. See the Debugging section below.

If the config variable is not set, the package will look for a file named `config.yaml` at the
package root location. If neither the environment variable is set, or this file exists, the
initialisation will fail and exit with exit code `1`.

## Installation
```
git clone https://github.com/metno/discovery-metadata-catalog-ingestor

cd discovery-metadata-catalog-ingestor

mkdir workdir

cd workdir

mkdir rejected

```
Create the file `config.yaml` based on `example-config.yaml` and fill it with the following:

```
dmci:
  distributors:
    - file
    - pycsw
    - solr
  distributor_cache: workdir
  rejected_jobs_path: workdir/rejected
  max_permitted_size: 100000
  mmd_xsl_path: path/to/mmd/xslt/mmd-to-geonorge.xsl
  mmd_xsd_path: path/to/mmd/xsd/mmd_strict.xsd
  mmd_v3_to_v4_xsl_path: path/to/mmd/xslt/mmdv3-to-mmdv4.xsl
  path_to_parent_list: parent-uuid-list.xml

pycsw:
  csw_service_url: http://localhost

customization:
  catalog_url: https://catalog url
  env_string: null
  
file:
  file_archive_path: workdir

solr:
  solr_service_url: http://localhost
  solr_username: username
  solr_password: psw
  missing_parent_fail: true
  commit_on_delete: false
```

By default, the Solr distributor rejects a child insert or update if the parent is missing.
It does not request a commit on insert or update. Set `commit_on_delete: true` to request
an explicit commit after a successful delete. See [Solr distribution](DOCUMENTATION.md#solr-distribution).

## Usage

To start the API run:

```python
python dmci_start_api.py
```

Then you can post with curl to the api - endpoint:

```bash
# Validate, insert, create and update call signature
curl --data-binary "@<PATH_TO_MMD_FILE>" localhost:5000/v1/validate
# Delete works differently
curl -X POST localhost:5000/v1/delete/<UUID_OF_FILE_TO_DELETE>

```
Available commands are: validate, insert or create, update, and delete. Note that insert and create is the same - insert will be removed in the next major version (1.0).

The API uses HTTP return codes, and expected returns are:

    200 for validated and queued requests.
    404 for non-implemented commands.
    413 for files being bigger than threshold (Default is 10MB, given as max_permitted_size)
    500 for validation errors and other internal server problems
    507 if file could not be saved to the work queue

## Design

![C4 component diagram](./dmci-component-diagram.png)

## Tests

The tests use `pytest`. To run all tests for all modules, run:
```bash
python -m pytest -vv
```

To add coverage, and to optionally generate a coverage report in HTML, run:
```bash
python -m pytest -vv --cov=dmci --cov-report=term-missing --cov-report=html
```
Coverage requires the `pytest-cov` package.

## Debugging

To increase logging level to include info and debug messages, set the environment variable
`DMCI_LOGLEVEL` to the desired level. Valid levels are `CRITICAL`, `ERROR`, `WARNING`, `INFO`, and
`DEBUG`.

## License

Copyright 2021 MET Norway

Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
compliance with the License. You may obtain a copy of the License at
http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software distributed under the License
is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
implied. See the License for the specific language governing permissions and limitations under the
License.

See Also: [LICENSE](https://raw.githubusercontent.com/metno/discovery-metadata-catalog-ingestor/main/LICENSE)

## Running Copilot with guardrails

Start Copilot via `./copilot-safe.sh` to deny risky git commands
(`checkout`, `switch`, `stash`, `reset`, `rebase`, `push`); run these
yourself. Extra arguments are passed on to `copilot`.

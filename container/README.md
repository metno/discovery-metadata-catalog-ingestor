# dmci, discovery metadata catalog ingestor

Containerization of https://github.com/metno/discovery-metadata-catalog-ingestor. By default this container uses a configuration file which is included in the container. Override it by mounting in your own.

Default `config.yaml`:

```yaml
dmci:
  distributors:
    - file
    - pycsw
  distributor_cache: workdir
  rejected_jobs_path: rejected
  max_permitted_size: 100000
  mmd_xsl_path: /usr/share/mmd/xslt/mmd-to-geonorge.xsl
  mmd_xsd_path: /usr/share/mmd/xsd/mmd_strict.xsd
  mmd_v3_to_v4_xsl_path: /usr/share/mmd/xslt/mmdv3-to-mmdv4.xsl
  path_to_parent_list: parent-uuid-list.xml
pycsw:
  csw_service_url: http://localhost

customization:
  catalog_url: http://localhost
  env_string: dev

file:
  file_archive_path: archive
```

Relative paths are resolved against the working directory of the
service. The MMD files under `/usr/share/mmd` come from the MMD release
given by `MMD_VERSION` in the `Dockerfile`. Records that are valid MMD v3
but not MMD v4 are converted with `mmdv3-to-mmdv4.xsl` (see
`DOCUMENTATION.md` in the repository).

## Supported tags

* `latest` --- build of latest `main` branch.

## Exposes ports

* `8000` --- `dmci` listens on port `8000`.

## Volumes / mounts

* `/workdir` --- temporary storage for work queue.
* `/archive` --- archive directory for persistent storage for the work queue
* `/rejected` --- rejected jobs and the reasons, kept for manual inspection.
* `/config.yaml` --- where to mount in configuration file.

## Build

```bash
podman build -t dmci .
```

## Run

```bash
mkdir workdir
podman run --rm -ti -p 8000:8000 -v config.yml:/config.yml:ro -v $(pwd)/workdir:/workdir localhost/dmci:latest
```

#!/usr/bin/env bash
# Start or stop a throwaway local Solr core with the metsis-solr-configset
# schema, for tests/test_dist/test_solr_integration.py. "start" always
# creates a fresh, empty core; nothing is persisted.
# Usage: ./run_solr_local.sh start|stop
# Overrides: CONTAINER_RUNTIME (podman|docker), SOLR_VERSION, SOLR_PORT,
#            SOLR_CONFIGSET_DIR (default ../metsis-solr-configset)

set -o errexit
set -o nounset
set -o pipefail

RUNTIME="${CONTAINER_RUNTIME:-podman}"
SOLR_VERSION="${SOLR_VERSION:-9.11.0}"
SOLR_PORT="${SOLR_PORT:-8983}"
CONFIGSET_DIR="${SOLR_CONFIGSET_DIR:-../metsis-solr-configset}"
CONTAINER="dmci-solr-test"
IMAGE="localhost/dmci-solr-test:${SOLR_VERSION}"
CORE="adc"
STARTUP_TIMEOUT=180

cd "$(dirname "${BASH_SOURCE[0]}")" || exit 2

stop_solr() {
    # Also remove the anonymous /var/solr volume of the solr image.
    # Ignore the error if no such container exists.
    "${RUNTIME}" rm --force --volumes "${CONTAINER}" >/dev/null 2>&1 || true
}

start_solr() {
    local configset url waited=0
    if [[ ! -f "${CONFIGSET_DIR}/conf/schema.xml" || ! -d "${CONFIGSET_DIR}/models" ]]; then
        echo "No configset with conf/schema.xml and models/ in ${CONFIGSET_DIR}" >&2
        echo "Set SOLR_CONFIGSET_DIR to a metsis-solr-configset checkout" >&2
        exit 1
    fi
    configset="$(cd "${CONFIGSET_DIR}" && pwd)"
    echo "Configset: ${configset} ($(git -C "${configset}" describe --tags --always 2>/dev/null \
        || echo 'not a git checkout'))"

    "${RUNTIME}" build --quiet --build-arg "SOLR_VERSION=${SOLR_VERSION}" \
        --tag "${IMAGE}" tests/solr >/dev/null
    stop_solr
    "${RUNTIME}" run --detach --name "${CONTAINER}" \
        --publish "127.0.0.1:${SOLR_PORT}:8983" \
        --volume "${configset}/conf:/configsets/${CORE}/conf:ro" \
        --volume "${configset}/models:/var/solr/models:ro" \
        "${IMAGE}" solr-precreate "${CORE}" "/configsets/${CORE}" >/dev/null

    url="http://127.0.0.1:${SOLR_PORT}/solr/${CORE}"
    until curl -fsS "${url}/admin/ping?wt=json" 2>/dev/null | grep -q '"status":"OK"'; do
        if (( waited >= STARTUP_TIMEOUT )); then
            echo "Solr core ${CORE} not ready after ${STARTUP_TIMEOUT} s; last log lines:" >&2
            "${RUNTIME}" logs --tail 40 "${CONTAINER}" >&2 || true
            exit 1
        fi
        sleep 3
        waited=$((waited + 3))
    done
    echo "Solr ${SOLR_VERSION} ready after ${waited} s (${RUNTIME}, container ${CONTAINER})"
    echo "Run: DMCI_SOLR_TEST_URL=${url} pytest -v tests/test_dist/test_solr_integration.py"
}

case "${1:-}" in
    start) start_solr ;;
    stop) stop_solr && echo "Removed container ${CONTAINER}" ;;
    *) echo "Usage: $0 start|stop" >&2; exit 2 ;;
esac

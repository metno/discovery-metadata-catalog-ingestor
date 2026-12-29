#!/usr/bin/env bash
# Fetch the MMD schema and XSLT used by the tests and by run_dummy.sh.
# The version is read from MMD_VERSION in the Dockerfile, so the
# container and the tests always use the same MMD release.
# Usage: tests/fetch_mmd.sh   (override: MMD_VERSION=v3.5.2 tests/fetch_mmd.sh)

set -o errexit
set -o nounset
set -o pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DST="${ROOT}/tests/files/mmd"
MARKER="${DST}/.mmd_version"
MMD_REPO="$(sed -nE 's/^ARG MMD_REPO=(.*)$/\1/p' "${ROOT}/Dockerfile")"
MMD_VERSION="${MMD_VERSION:-$(sed -nE 's/^ARG MMD_VERSION=(.*)$/\1/p' "${ROOT}/Dockerfile")}"

if [[ -z "${MMD_REPO}" || -z "${MMD_VERSION}" ]]; then
    echo "Could not read MMD_REPO/MMD_VERSION from Dockerfile" >&2
    exit 1
fi

if [[ -f "${MARKER}" && "$(cat "${MARKER}")" == "${MMD_VERSION}" \
    && -f "${DST}/mmd.xsd" && -f "${DST}/mmd-to-geonorge.xsl" ]]; then
    echo "MMD ${MMD_VERSION} already present in ${DST}"
    exit 0
fi

TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

echo "Fetching MMD ${MMD_VERSION} from ${MMD_REPO}"
git -c advice.detachedHead=false clone --quiet --depth 1 \
    --branch "${MMD_VERSION}" "${MMD_REPO}" "${TMP}/mmd"

mkdir -p "${DST}"
cp -a "${TMP}"/mmd/xsd/*.xsd "${DST}/"
cp -a "${TMP}/mmd/xslt/mmd-to-geonorge.xsl" "${DST}/"
# Same rewrite as in the Dockerfile: use the local xml.xsd
sed -Ei 's#http\://www.w3.org/2001/(xml.xsd)#\1#g' "${DST}"/*.xsd
echo "${MMD_VERSION}" > "${MARKER}"
echo "MMD ${MMD_VERSION} installed in ${DST}"

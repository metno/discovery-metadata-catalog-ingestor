#!/usr/bin/env bash
# Fetch the MMD schema and XSLT used by the tests and by run_dummy.sh.
# The version is read from MMD_VERSION in the Dockerfile, so the
# container and the tests always use the same MMD release.
# Usage: tests/fetch_mmd.sh   (override: MMD_VERSION=<tag> tests/fetch_mmd.sh;
# the tag must be v4.0 or later, which has xslt/mmdv3-to-mmdv4.xsl)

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
    && -f "${DST}/xsd/mmd.xsd" && -f "${DST}/xslt/mmd-to-geonorge.xsl" \
    && -f "${DST}/xslt/mmdv3-to-mmdv4.xsl" && -f "${DST}/thesauri/mmd-vocabulary.xml" ]]; then
    echo "MMD ${MMD_VERSION} already present in ${DST}"
    exit 0
fi

TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

echo "Fetching MMD ${MMD_VERSION} from ${MMD_REPO}"
git -c advice.detachedHead=false clone --quiet --depth 1 \
    --branch "${MMD_VERSION}" "${MMD_REPO}" "${TMP}/mmd"

# Same layout as /usr/share/mmd in the container: the v3-to-v4
# converter reads ../thesauri/mmd-vocabulary.xml relative to xslt/.
# Remove earlier copies, but keep the tracked parent-uuid-list.xml.
mkdir -p "${DST}"
find "${DST}" -mindepth 1 ! -name parent-uuid-list.xml -delete
mkdir -p "${DST}/xsd" "${DST}/xslt" "${DST}/thesauri"
cp -a "${TMP}"/mmd/xsd/*.xsd "${DST}/xsd/"
cp -a "${TMP}/mmd/xslt/mmd-to-geonorge.xsl" "${TMP}/mmd/xslt/mmdv3-to-mmdv4.xsl" "${DST}/xslt/"
cp -a "${TMP}/mmd/thesauri/mmd-vocabulary.xml" "${DST}/thesauri/"
# Same rewrite as in the Dockerfile: use the local xml.xsd
sed -Ei 's#http\://www.w3.org/2001/(xml.xsd)#\1#g' "${DST}"/xsd/*.xsd
echo "${MMD_VERSION}" > "${MARKER}"
echo "MMD ${MMD_VERSION} installed in ${DST}"

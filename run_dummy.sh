#!/usr/bin/env bash
# Start the DMCI API with dummy_config.yaml (file distributor only).
# Usage: ./run_dummy.sh   (env name override: DMCI_ENV=name ./run_dummy.sh)

set -o errexit
set -o nounset
set -o pipefail

ENV_NAME="${DMCI_ENV:-dmci}"
TMP_ROOT="/tmp/dmci_dummy"

cd "$(dirname "${BASH_SOURCE[0]}")" || exit 2

mkdir -p "${TMP_ROOT}/cache" "${TMP_ROOT}/rejected" "${TMP_ROOT}/archive"

tests/fetch_mmd.sh

DMCI_CONFIG=dummy_config.yaml mamba run -n "${ENV_NAME}" python dmci_start_api.py

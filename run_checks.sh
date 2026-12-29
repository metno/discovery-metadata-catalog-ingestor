#!/usr/bin/env bash
# Run all formal checks; every checker runs even if one fails.
# Usage: ./run_checks.sh   (env name override: CHECK_ENV=name ./run_checks.sh)

set -o nounset
set -o pipefail

ENV_NAME="${CHECK_ENV:-dmci}"
MAX_COMPLEXITY=19
PY_DIRS=(dmci tests)
PY_FILES=(dmci "dmci_start_api.py" setup.py tests)

cd "$(dirname "${BASH_SOURCE[0]}")" || exit 2

declare -a NAMES=()
declare -a RESULTS=()

run_check() {
    local name="$1"
    shift
    echo "=== ${name}: $*"
    if mamba run -n "${ENV_NAME}" "$@"; then
        RESULTS+=("PASS")
    else
        RESULTS+=("FAIL")
    fi
    NAMES+=("${name}")
}

if ! command -v mamba >/dev/null 2>&1; then
    echo "mamba not found; cannot run checks" >&2
    exit 2
fi

run_check py_compile python -m compileall -q "${PY_DIRS[@]}" dmci_start_api.py setup.py
run_check codespell codespell --skip "tests/temp,tests/files" \
    --ignore-regex '^\s*b?"[^"]*"\s*$' "${PY_FILES[@]}" README.md
run_check ruff ruff check "${PY_FILES[@]}"
run_check pylint pylint dmci dmci_start_api.py
run_check flake8 flake8 "${PY_FILES[@]}"
run_check mypy mypy --ignore-missing-imports dmci
run_check complexipy complexipy --max-complexity-allowed "${MAX_COMPLEXITY}" dmci
run_check mmd_fetch bash tests/fetch_mmd.sh
run_check pytest pytest -q
run_check shellcheck shellcheck run_checks.sh run_dummy.sh run_solr_local.sh tests/fetch_mmd.sh

echo
echo "=== SUMMARY (env: ${ENV_NAME})"
status=0
for i in "${!NAMES[@]}"; do
    printf '%-12s %s\n' "${NAMES[$i]}" "${RESULTS[$i]}"
    [[ "${RESULTS[$i]}" == "PASS" ]] || status=1
done
exit "${status}"

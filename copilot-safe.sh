#!/usr/bin/env bash
# Start Copilot CLI with risky git commands denied (deny rules win over
# every allow rule, including --allow-all). Run git commands yourself.
set -o errexit
set -o nounset
set -o pipefail

DENIED_GIT_COMMANDS=(checkout switch stash reset rebase push)

deny_args=()
for cmd in "${DENIED_GIT_COMMANDS[@]}"; do
    deny_args+=("--deny-tool=shell(git ${cmd})")
done

exec copilot "${deny_args[@]}" "$@"

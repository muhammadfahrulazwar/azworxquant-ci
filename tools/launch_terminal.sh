#!/usr/bin/env sh
set -eu
cd "$(dirname "$0")/.."
exec "${AQ_TERMINAL_PYTHON:-python3}" -m azworxquant.v6.terminal "$@"

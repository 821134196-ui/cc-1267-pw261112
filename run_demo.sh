#!/usr/bin/env bash
# Run the full end-to-end demonstration (three scenarios + comparison).
set -euo pipefail
cd "$(dirname "$0")"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONUNBUFFERED=1
exec python3 -m harness.demo "$@"

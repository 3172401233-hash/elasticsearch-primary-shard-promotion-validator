#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

python3 -m compileall -q shard_promotion_validator tests validate.py run_validator.py validator.py
python3 -m unittest discover -s tests -v
python3 validate.py "$@"

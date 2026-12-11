#!/usr/bin/env python3
"""Root acceptance entry point used by ``./run_checks.sh``."""

from shard_promotion_validator.acceptance import main


if __name__ == "__main__":
    raise SystemExit(main())

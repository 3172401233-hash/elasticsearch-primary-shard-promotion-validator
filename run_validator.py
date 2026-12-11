#!/usr/bin/env python3
"""Compatibility entry point name for the shard promotion validator."""

from shard_promotion_validator.acceptance import main


if __name__ == "__main__":
    raise SystemExit(main())

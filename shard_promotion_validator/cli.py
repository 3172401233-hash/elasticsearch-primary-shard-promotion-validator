"""Command-line entry point for the shard promotion validator."""

from __future__ import annotations

from typing import List, Optional

from .acceptance import main as acceptance_main


def main(argv: Optional[List[str]] = None) -> int:
    return acceptance_main(argv)


if __name__ == "__main__":
    raise SystemExit(main())

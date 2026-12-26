"""Runs the checker: ``python -m ferricstore.check``."""

import sys

from ferricstore.check.cli import main

if __name__ == "__main__":
    sys.exit(main())

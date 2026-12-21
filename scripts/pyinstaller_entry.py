"""Entry point for the standalone binaries (PyInstaller runs this file as a script, so imports are absolute)."""

import sys

from sparkcheck.cli import main

if __name__ == "__main__":
    sys.exit(main())

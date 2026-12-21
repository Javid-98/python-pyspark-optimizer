"""`python -m sparkcheck ...` works on every OS, even when the `sparkcheck` script is not on PATH."""

import sys

from .cli import main

sys.exit(main())

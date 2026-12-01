#!/usr/bin/env python3
"""命令行自举入口：python -I bc.py <子命令> ..."""
import os
import sys

_ROOT = os.path.dirname(os.path.abspath(__file__))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from buildcache.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())

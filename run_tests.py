#!/usr/bin/env python3
"""测试一键入口。

用 -I（隔离模式）运行时 Python 不会把当前目录加入 sys.path，
因此这里按 __file__ 自行注入仓库根目录，再调用测试套件。
"""
import os
import sys

_ROOT = os.path.dirname(os.path.abspath(__file__))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

# 测试统一使用短租约，把故障恢复的等待压到秒级（必须在导入 buildcache 前设置）
os.environ.setdefault("BUILDCACHE_LEASE_TTL", "2")

from tests.runner import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())

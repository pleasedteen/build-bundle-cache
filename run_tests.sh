#!/usr/bin/env bash
# 一条命令跑完全部测试（多进程读写 + 故障恢复），80 秒内输出可读结果。
set -euo pipefail
cd "$(dirname "$0")"
exec python3 -I run_tests.py

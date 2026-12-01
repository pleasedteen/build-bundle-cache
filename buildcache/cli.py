"""命令行入口。

示例
====

::

    python -m buildcache.cli init ./cache --total-quota 1GB --published-quota 256MB
    JOB=$(python -m buildcache.cli begin ./cache build/42)
    python -m buildcache.cli put ./cache "$JOB" target/app.bin --file ./app.bin
    python -m buildcache.cli publish ./cache "$JOB"
    python -m buildcache.cli fetch ./cache build/42 --name target/app.bin --out ./got.bin
    python -m buildcache.cli status ./cache
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Optional

from .core import Cache
from .errors import BuildCacheError, KeyNotFound, QuotaExceeded

SIZE_UNITS = {"B": 1, "KB": 1024, "MB": 1024**2, "GB": 1024**3, "TB": 1024**4}


def parse_size(text: str) -> int:
    text = text.strip().upper()
    for unit, factor in sorted(SIZE_UNITS.items(), key=lambda kv: -len(kv[0])):
        if text.endswith(unit):
            num = text[: -len(unit)].strip()
            return int(float(num) * factor)
    return int(text)


def human_size(num: int) -> str:
    value = float(num)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if value < 1024 or unit == "TB":
            return f"{value:.1f}{unit}" if unit != "B" else f"{int(value)}B"
        value /= 1024
    return f"{num}B"


def _print(obj, as_json: bool) -> None:
    if as_json:
        print(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(_format_human(obj))


def _format_human(obj) -> str:
    if "total_quota" in obj and "groups" in obj:
        lines = [
            f"缓存: {obj['root']}",
            f"总额度: {human_size(obj['total_used'])}/{human_size(obj['total_quota'])}"
            f"  已发布: {human_size(obj['published_used'])}/{human_size(obj['published_quota'])}"
            f"  暂存: {human_size(obj['staging_used'])}"
            f"  待清理: {human_size(obj['trash_used'])} ({obj['trash_groups']} 组)",
            f"暂存作业: {len(obj['jobs'])}  读取固定: {len(obj['pins'])}",
        ]
        for g in obj["groups"]:
            pin = " [固定中]" if g["pinned"] else ""
            lines.append(
                f"  - {g['key']}: {human_size(g['size'])}"
                f" 最近命中 {g['last_hit']:.3f}{pin}"
            )
        for j in obj["jobs"]:
            lines.append(
                f"  · 暂存 {j['job_id'][:12]} key={j['key']} "
                f"{human_size(j['size'])} ({j['state']})"
            )
        return "\n".join(lines)
    if "dead_jobs_cleaned" in obj:
        lines = ["恢复报告:"]
        for k, v in obj.items():
            lines.append(f"  {k}: {v}")
        return "\n".join(lines)
    return json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="buildcache", description="本地多进程构建缓存")
    p.add_argument("--json", action="store_true", help="输出 JSON")
    sub = p.add_subparsers(dest="cmd", required=True)

    sp = sub.add_parser("init", help="初始化缓存")
    sp.add_argument("root")
    sp.add_argument("--total-quota", required=True, type=parse_size)
    sp.add_argument("--published-quota", required=True, type=parse_size)

    sp = sub.add_parser("begin", help="开始暂存作业，输出 job id")
    sp.add_argument("root")
    sp.add_argument("key")
    sp.add_argument("--job-id", default=None)

    sp = sub.add_parser("put", help="暂存一个正文产物")
    sp.add_argument("root")
    sp.add_argument("job_id")
    sp.add_argument("name")
    grp = sp.add_mutually_exclusive_group(required=True)
    grp.add_argument("--file", help="从本地文件流式拷贝")
    grp.add_argument("--stdin", action="store_true", help="从标准入读取字节")

    sp = sub.add_parser("abandon", help="放弃暂存作业")
    sp.add_argument("root")
    sp.add_argument("job_id")

    sp = sub.add_parser("publish", help="整组发布")
    sp.add_argument("root")
    sp.add_argument("job_id")

    sp = sub.add_parser("fetch", help="按键读取已发布产物")
    sp.add_argument("root")
    sp.add_argument("key")
    sp.add_argument("--name", required=True)
    sp.add_argument("--out", help="输出文件，缺省输出到标准出")

    sp = sub.add_parser("status", help="查看缓存状态")
    sp.add_argument("root")

    sp = sub.add_parser("recover", help="崩溃恢复并输出报告")
    sp.add_argument("root")

    sp = sub.add_parser("gc", help="恢复对账并清理待回收正文")
    sp.add_argument("root")

    sp = sub.add_parser("purge-trash", help="清理待回收正文")
    sp.add_argument("root")

    sp = sub.add_parser("compact", help="压缩操作日志（快照）")
    sp.add_argument("root")
    return p


def main(argv: Optional[list] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.cmd == "init":
            Cache.init_cache(args.root, args.total_quota, args.published_quota).close()
            _print({"root": os.path.abspath(args.root), "initialized": True},
                   args.json)
            return 0

        if args.cmd == "begin":
            with Cache.open(args.root) as cache:
                job_id = cache.begin(args.key, args.job_id)
            print(job_id)
            return 0

        if args.cmd == "put":
            with Cache.open(args.root) as cache:
                if args.stdin:
                    cache.put(args.job_id, args.name, sys.stdin.buffer.read())
                else:
                    cache.put_file(args.job_id, args.name, args.file)
            _print({"job_id": args.job_id, "name": args.name, "staged": True},
                   args.json)
            return 0

        if args.cmd == "abandon":
            with Cache.open(args.root) as cache:
                cache.abandon(args.job_id)
            _print({"job_id": args.job_id, "abandoned": True}, args.json)
            return 0

        if args.cmd == "publish":
            with Cache.open(args.root) as cache:
                result = cache.publish(args.job_id)
            _print(result, args.json)
            return 0

        if args.cmd == "fetch":
            with Cache.open(args.root) as cache:
                try:
                    reader = cache.fetch(args.key)
                except KeyNotFound:
                    print(f"未命中: {args.key}", file=sys.stderr)
                    return 3
                with reader:
                    if args.out:
                        with reader.open(args.name) as src, open(
                            args.out, "wb"
                        ) as dst:
                            for chunk in iter(lambda: src.read(1 << 20), b""):
                                dst.write(chunk)
                        result = {"key": args.key, "name": args.name,
                                  "out": os.path.abspath(args.out)}
                    else:
                        with reader.open(args.name) as src:
                            sys.stdout.buffer.write(src.read())
                        return 0
            _print(result, args.json)
            return 0

        if args.cmd == "status":
            with Cache.open(args.root) as cache:
                _print(cache.status(), args.json)
            return 0

        if args.cmd == "recover":
            report = Cache.recover(args.root)
            _print(report, args.json)
            return 0

        if args.cmd == "gc":
            with Cache.open(args.root) as cache:
                _print(cache.gc(), args.json)
            return 0

        if args.cmd == "purge-trash":
            with Cache.open(args.root) as cache:
                purged = cache.purge_trash()
            _print({"purged": purged}, args.json)
            return 0

        if args.cmd == "compact":
            with Cache.open(args.root) as cache:
                cache.compact()
            _print({"compacted": True}, args.json)
            return 0

    except QuotaExceeded as exc:
        print(f"空间不足: {exc}", file=sys.stderr)
        return 2
    except BuildCacheError as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 1
    except FileNotFoundError as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 4
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

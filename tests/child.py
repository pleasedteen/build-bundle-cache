"""多进程测试用的子进程脚本。

每个子命令都自包含、只通过文件系统与缓存交互，结果以 JSON 写到
父进程指定的结果文件，便于父进程断言。

注意：进程内每个缓存操作都重新 ``Cache.open``，保证每次临界区都从
最新日志重建状态；进程 PID 不变，因此它创建的暂存作业仍归属自己。

运行方式（在仓库根目录）::

    python -I tests/child.py <subcmd> ...
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

# -I 隔离模式下自行注入仓库根目录
_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from buildcache import Cache, IntegrityError, KeyNotFound, QuotaExceeded
from buildcache.util import sha256_hex
from tests.fixtures import build_group


def _write_result(path: str, payload: dict) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False)


def _wait_gate(path: str, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    while not os.path.exists(path):
        if time.time() > deadline:
            raise TimeoutError(f"等待 gate 超时: {path}")
        time.sleep(0.01)


def cmd_stage_full(args) -> None:
    """完整跑完 begin -> put(全部夹具) -> [等待 gate] -> publish/abandon。

    每个操作独立开关缓存，模拟真实构建器“多次短连接”的用法。
    """
    result = {"pid": os.getpid()}
    try:
        with Cache.open(args.root) as cache:
            job = cache.begin(args.key, args.job_id or None)
        result["job_id"] = job
        for art in build_group(args.group):
            with Cache.open(args.root) as cache:
                cache.put(job, art.name, art.data)
        if args.gate_before_publish:
            _wait_gate(args.gate_before_publish)
        with Cache.open(args.root) as cache:
            if args.abandon:
                cache.abandon(job)
                result["outcome"] = "abandoned"
            else:
                result["publish"] = cache.publish(job)
                result["outcome"] = "published"
    except QuotaExceeded as exc:
        result.update(outcome="quota_exceeded", error=str(exc))
    except Exception as exc:  # 测试需要看到真实失败原因
        result.update(outcome="error", error=f"{type(exc).__name__}: {exc}")
    _write_result(args.result, result)


def cmd_stage_only(args) -> None:
    """只做 begin + 全部 put，不发布：用于并发暂存配额压测。"""
    result = {"pid": os.getpid()}
    try:
        with Cache.open(args.root) as cache:
            job = cache.begin(args.key, args.job_id or None)
        result["job_id"] = job
        for art in build_group(args.group):
            with Cache.open(args.root) as cache:
                cache.put(job, art.name, art.data)
        result["outcome"] = "staged"
    except QuotaExceeded as exc:
        result.update(outcome="quota_exceeded", error=str(exc))
    except Exception as exc:
        result.update(outcome="error", error=f"{type(exc).__name__}: {exc}")
    _write_result(args.result, result)


def cmd_slow_stager(args) -> None:
    """长寿命暂存者：begin + put 后挂住，用来验证恢复会保留存活作业。"""
    result = {"pid": os.getpid()}
    try:
        with Cache.open(args.root) as cache:
            cache.begin(args.key, args.job_id)
        arts = build_group(args.group)
        with Cache.open(args.root) as cache:
            cache.put(args.job_id, arts[0].name, arts[0].data)
        _write_result(args.result,
                      {"pid": os.getpid(), "job_id": args.job_id, "ready": True})
        # 等待期间用后台续租保持“作业仍在运行”的语义
        with Cache.open(args.root) as cache:
            with cache.keepalive_job(args.job_id):
                _wait_gate(args.stop_gate, timeout=args.alive_seconds)
    except TimeoutError:
        # gate 一直没来属于预期：父进程最后统一清理
        pass
    except Exception as exc:
        _write_result(args.result,
                      {"pid": os.getpid(), "error": f"{type(exc).__name__}: {exc}"})


def cmd_publish_crash(args) -> None:
    """带崩溃钩子的发布进程：在指定点 os._exit 模拟 SIGKILL。"""
    if args.hook:
        os.environ["BUILDCACHE_CRASH_HOOK"] = args.hook
    result = {"pid": os.getpid(), "hook": args.hook}
    try:
        with Cache.open(args.root) as cache:
            cache.begin(args.key, args.job_id)
        for art in build_group(args.group):
            with Cache.open(args.root) as cache:
                cache.put(args.job_id, art.name, art.data)
        with Cache.open(args.root) as cache:
            cache.publish(args.job_id)
        result["outcome"] = "published"
    except QuotaExceeded as exc:
        result.update(outcome="quota_exceeded", error=str(exc))
    except SystemExit:
        raise
    except Exception as exc:
        result.update(outcome="error", error=f"{type(exc).__name__}: {exc}")
    if os.environ.get("BUILDCACHE_CRASH_HOOK"):
        # 命中钩子时进程直接退出，不写结果；没命中才写
        return
    _write_result(args.result, result)


def cmd_fetch(args) -> None:
    """一次性读取并逐字节校验夹具内容。"""
    result = {"pid": os.getpid(), "key": args.key}
    try:
        with Cache.open(args.root) as cache:
            with cache.fetch(args.key) as reader:
                expected = {a.name: a for a in build_group(args.group)}
                for name in expected:
                    got = reader.read(name)
                    if got != expected[name].data:
                        raise IntegrityError(f"内容不一致: {name}")
                result["names"] = reader.names
        result["outcome"] = "hit"
    except KeyNotFound:
        result["outcome"] = "miss"
    except IntegrityError as exc:
        result.update(outcome="integrity_error", error=str(exc))
    except Exception as exc:
        result.update(outcome="error", error=f"{type(exc).__name__}: {exc}")
    _write_result(args.result, result)


def cmd_slow_fetch(args) -> None:
    """长寿命读取：固定一个组并挂住，验证回收/发布不会挤掉正在读的组。"""
    result = {"pid": os.getpid(), "key": args.key}
    try:
        with Cache.open(args.root) as cache:
            with cache.fetch(args.key) as reader:
                result["pin_id"] = reader.pin_id
                first = reader.names[0]
                result["first_artifact"] = first
                result["first_bytes_sha"] = sha256_hex(reader.read(first))
                _write_result(args.result, dict(result))
                _wait_gate(args.release_gate, timeout=args.hold_seconds)
                # 释放前再读一次：正文必须还在且一致
                reread = reader.read(first)
                if sha256_hex(reread) != result["first_bytes_sha"]:
                    raise IntegrityError("固定期间正文被破坏")
                result["reread_ok"] = True
    except KeyNotFound:
        result["outcome"] = "miss"
    except TimeoutError:
        pass
    except Exception as exc:
        result.update(outcome="error", error=f"{type(exc).__name__}: {exc}")
    _write_result(args.result, result)


def cmd_status(args) -> None:
    with Cache.open(args.root) as cache:
        _write_result(args.result, cache.status())


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="tests.child")
    sub = p.add_subparsers(dest="cmd", required=True)

    sp = sub.add_parser("stage-full")
    sp.add_argument("root")
    sp.add_argument("key")
    sp.add_argument("group")
    sp.add_argument("result")
    sp.add_argument("--job-id", default=None)
    sp.add_argument("--abandon", action="store_true")
    sp.add_argument("--gate-before-publish", default=None)
    sp.set_defaults(func=cmd_stage_full)

    sp = sub.add_parser("stage-only")
    sp.add_argument("root")
    sp.add_argument("key")
    sp.add_argument("group")
    sp.add_argument("result")
    sp.add_argument("--job-id", default=None)
    sp.set_defaults(func=cmd_stage_only)

    sp = sub.add_parser("slow-stager")
    sp.add_argument("root")
    sp.add_argument("key")
    sp.add_argument("group")
    sp.add_argument("result")
    sp.add_argument("stop_gate")
    sp.add_argument("--job-id", required=True)
    sp.add_argument("--alive-seconds", type=float, default=60.0)
    sp.set_defaults(func=cmd_slow_stager)

    sp = sub.add_parser("publish-crash")
    sp.add_argument("root")
    sp.add_argument("key")
    sp.add_argument("group")
    sp.add_argument("result")
    sp.add_argument("--job-id", required=True)
    sp.add_argument("--hook", default="before_rename",
                    choices=["before_rename", "before_commit", "before_move",
                             "after_commit", "commit_done",
                             "after_old_move", "after_old_moved",
                             "after_move_old", "old_group_moved",
                             "after_replace_old",
                             "after_rename", "after_new_rename",
                             "after_done", "after_publish", "publish_done",
                             "after_publish_done", "published"])
    sp.set_defaults(func=cmd_publish_crash)

    sp = sub.add_parser("fetch")
    sp.add_argument("root")
    sp.add_argument("key")
    sp.add_argument("group")
    sp.add_argument("result")
    sp.set_defaults(func=cmd_fetch)

    sp = sub.add_parser("slow-fetch")
    sp.add_argument("root")
    sp.add_argument("key")
    sp.add_argument("group")
    sp.add_argument("result")
    sp.add_argument("release_gate")
    sp.add_argument("--hold-seconds", type=float, default=60.0)
    sp.set_defaults(func=cmd_slow_fetch)

    sp = sub.add_parser("status")
    sp.add_argument("root")
    sp.add_argument("result")
    sp.set_defaults(func=cmd_status)
    return p


if __name__ == "__main__":
    args = build_parser().parse_args()
    args.func(args)

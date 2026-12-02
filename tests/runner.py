"""一条命令跑完的测试套件：多进程读写 + 故障恢复 + 配额/回收语义。

直接运行::

    python -I -m tests.runner
    bash run_tests.sh

只使用标准库；每个用例独立临时缓存，输出可读的中文结果。
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from typing import Any, Dict, List, Optional

from buildcache import Cache, IntegrityError, KeyNotFound, QuotaExceeded
from buildcache.core import LEASE_TTL
from buildcache.journal import Journal
from buildcache.util import read_json
from tests.fixtures import build_group, group_size, manifest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ALPHA = group_size("alpha")   # 6144
BETA = group_size("beta")     # 4096
GAMMA = group_size("gamma")   # 2048
DELTA = group_size("delta")   # 5632


# ---------------------------------------------------------------- 进程辅助
def spawn_child(*args: str, env: Optional[Dict[str, str]] = None,
                cwd: Optional[str] = None) -> subprocess.Popen:
    cmd = [sys.executable, "-I", os.path.join(REPO_ROOT, "tests", "child.py"),
           *args]
    # 测试统一使用短租约，把故障恢复的等待时间压到秒级
    full_env = {"BUILDCACHE_LEASE_TTL": "2"}
    full_env.update(os.environ)
    if env:
        full_env.update(env)
    return subprocess.Popen(
        cmd,
        cwd=cwd or REPO_ROOT,
        env=full_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def wait_result(path: str, timeout: float = 20.0) -> Dict[str, Any]:
    deadline = time.time() + timeout
    while not os.path.exists(path):
        if time.time() > deadline:
            raise TimeoutError(f"等待结果文件超时: {path}")
        time.sleep(0.01)
    time.sleep(0.02)  # 让写入方 close 完文件
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def touch(path: str) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("go\n")


def wait_until(deadline_s: float, predicate, interval: float = 0.05):
    while time.time() < deadline_s:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    return predicate()


def wait_lease_expiry() -> None:
    """等待持有者租约自然过期（被杀进程无法再续租）。"""
    time.sleep(LEASE_TTL + 0.5)


def _retry_fetch(root: str, key: str, group: str, result_path: str) -> bool:
    """同步重跑一次 fetch 子进程，命中返回 True。"""
    proc = spawn_child("fetch", root, key, group, result_path)
    proc.wait(timeout=15)
    if proc.returncode != 0:
        return False
    return wait_result(result_path).get("outcome") == "hit"


def child_fetch(root: str, key: str, group: str, result_path: str,
                timeout: float = 20.0) -> Dict[str, Any]:
    """跑一个一次性多进程 fetch 子进程并返回结果 JSON（子进程内逐字节校验）。"""
    proc = spawn_child("fetch", root, key, group, result_path)
    proc.wait(timeout=timeout)
    if proc.returncode != 0:
        stderr = ""
        try:
            stderr = proc.stderr.read()[-800:] if proc.stderr else ""
        except Exception:
            pass
        return {"outcome": "error", "returncode": proc.returncode, "stderr": stderr}
    return wait_result(result_path)


class Suite:
    def __init__(self) -> None:
        self.passed = 0
        self.failed: List[str] = []
        self.current = ""
        self.tmp = tempfile.mkdtemp(prefix="buildcache-test-")

    def cache_dir(self, name: str) -> str:
        path = os.path.join(self.tmp, name)
        os.makedirs(path, exist_ok=True)
        return path

    def run(self) -> int:
        start = time.time()
        cases = [
            ("T1 暂存-发布-读取主流程与未命中", self.t1_happy_path),
            ("T2 完整性校验失败按未命中处理", self.t2_integrity),
            ("T3 放弃的暂存不可读且不影响已发布", self.t3_abandon),
            ("T4 并发暂存不得突破总额度", self.t4_concurrent_quota),
            ("T5 LRU 整组回收与读取固定保护", self.t5_lru_and_pin),
            ("T6 总额度满时回收即可发布，失败不破坏现有结果", self.t6_total_full),
            ("T7 SIGKILL 暂存者恢复：清理死亡、保留存活", self.t7_kill_stager),
            ("T8 发布中途 SIGKILL 的前滚与回滚", self.t8_publish_crash),
            ("T9 恢复开销不随健康已发布组增长", self.t9_recovery_cost),
            ("T10 CLI 端到端与退出码", self.t10_cli),
            ("T11 多进程混合读写与同键重发布", self.t11_mixed_concurrency),
            ("T12 搬走旧组后强杀：原子前滚、旧读者、反复恢复与额度释放",
             self.t12_old_move_crash),
            ("T13 发布生效后强杀与恢复顺序：反复恢复不覆盖后来发布",
             self.t13_recovery_order),
            ("T14 满总额度 LRU 发布、不足保留全部旧结果与同键回滚旧状态",
             self.t14_quota_and_same_key_rollback),
        ]
        for name, fn in cases:
            self.current = name
            print(f"\n▶ {name}")
            t0 = time.time()
            try:
                fn()
            except Exception:
                self.failed.append(name)
                print("  ✗ 失败:")
                for line in traceback.format_exc().splitlines():
                    print(f"      {line}")
            else:
                self.passed += 1
                print(f"  ✓ 通过（{time.time() - t0:.2f}s）")
        elapsed = time.time() - start
        print("\n" + "=" * 64)
        print(f"合计 {self.passed + len(self.failed)} 项，"
              f"通过 {self.passed}，失败 {len(self.failed)}，"
              f"总耗时 {elapsed:.1f}s")
        if self.failed:
            print("失败项:")
            for name in self.failed:
                print(f"  - {name}")
            return 1
        print("全部通过 ✅")
        return 0

    def check(self, cond: bool, msg: str) -> None:
        if not cond:
            raise AssertionError(msg)
        print(f"  · {msg}")

    # ------------------------------------------------------------------ T1
    def t1_happy_path(self) -> None:
        root = self.cache_dir("t1")
        Cache.init_cache(root, total_quota=100_000, published_quota=50_000)
        with Cache.open(root) as cache:
            job = cache.begin("k/alpha")
            for art in build_group("alpha"):
                cache.put(job, art.name, art.data)
            # 发布前任何进程都读不到
            miss = False
            try:
                cache.fetch("k/alpha")
            except KeyNotFound:
                miss = True
            self.check(miss, "发布前同键读取返回未命中")
            info = cache.publish(job)
            self.check(info["size"] == ALPHA, f"发布组正文 {ALPHA}B")
            st = cache.status()
            self.check(not st["jobs"], "发布后暂存作业已清空")
            self.check(st["published_used"] == ALPHA, "已发布额度统计正确")

        with Cache.open(root) as cache:
            with cache.fetch("k/alpha") as reader:
                for art in build_group("alpha"):
                    self.check(reader.read(art.name) == art.data,
                               f"产物逐字节一致: {art.name}")
                self.check(
                    reader.manifest["files"]
                    == sorted(manifest("alpha"), key=lambda f: f["name"]),
                    "清单含名称/长度/sha256",
                )
            try:
                cache.fetch("nope")
                raise AssertionError("应当未命中")
            except KeyNotFound:
                self.check(True, "未知键返回未命中")
        self.check(not os.listdir(os.path.join(root, "staging")),
                   "staging 目录已无遗留")

    # ------------------------------------------------------------------ T2
    def t2_integrity(self) -> None:
        root = self.cache_dir("t2")
        Cache.init_cache(root, 100_000, 100_000)
        with Cache.open(root) as cache:
            job = cache.begin("k1")
            for art in build_group("beta"):
                cache.put(job, art.name, art.data)
            cache.publish(job)

        # 外部篡改正文（模拟磁盘损坏/错误写入）
        with Cache.open(root) as cache:
            entry = cache.status()["groups"][0]
        group_dirs = os.listdir(os.path.join(root, "published"))
        target = os.path.join(root, "published", group_dirs[0], "target/lib.bin")
        with open(target, "r+b") as fh:
            fh.seek(0)
            fh.write(b"\x00" * 16)
        with Cache.open(root) as cache:
            try:
                cache.fetch("k1")
                raise AssertionError("篡改后应当校验失败")
            except IntegrityError:
                self.check(True, "校验和不匹配 -> IntegrityError，按未命中处理")

        # 删除一个正文
        os.unlink(target)
        with Cache.open(root) as cache:
            try:
                cache.fetch("k1")
                raise AssertionError("缺文件应当校验失败")
            except IntegrityError:
                self.check(True, "产物缺失 -> IntegrityError")

        # 重新发布同键可恢复可读
        with Cache.open(root) as cache:
            job = cache.begin("k1")
            for art in build_group("beta"):
                cache.put(job, art.name, art.data)
            cache.publish(job)
            with cache.fetch("k1") as reader:
                self.check(reader.read("target/lib.bin")
                           == build_group("beta")[0].data,
                           "重发布后读取恢复正常")

    # ------------------------------------------------------------------ T3
    def t3_abandon(self) -> None:
        root = self.cache_dir("t3")
        Cache.init_cache(root, 50_000, 50_000)
        with Cache.open(root) as cache:
            job = cache.begin("ghost")
            cache.put(job, "target/gamma.bin", build_group("gamma")[0].data)
        with Cache.open(root) as cache:
            try:
                cache.fetch("ghost")
                raise AssertionError("暂存内容不应可读")
            except KeyNotFound:
                self.check(True, "暂存内容对其他进程不可见")
        with Cache.open(root) as cache:
            cache.abandon(job)
            st = cache.status()
            self.check(st["staging_used"] == 0 and not st["jobs"],
                       "放弃后暂存额度释放、作业消失")
        self.check(not os.listdir(os.path.join(root, "staging")),
                   "放弃的暂存正文已删除")

    # ------------------------------------------------------------------ T4
    def t4_concurrent_quota(self) -> None:
        root = self.cache_dir("t4")
        work = self.cache_dir("t4-work")
        # 两组夹具无法同时完整暂存
        total = ALPHA + BETA - 100
        Cache.init_cache(root, total_quota=total, published_quota=total)
        r1 = os.path.join(work, "r1.json")
        r2 = os.path.join(work, "r2.json")
        p1 = spawn_child("stage-only", root, "k-alpha", "alpha", r1)
        p2 = spawn_child("stage-only", root, "k-beta", "beta", r2)
        # 并发暂存期间轮询：总额度任何时刻都不能被突破
        max_seen = 0
        deadline = time.time() + 15
        while time.time() < deadline and (
            not os.path.exists(r1) or not os.path.exists(r2)
        ):
            try:
                with Cache.open(root) as cache:
                    used = cache.status()["total_used"]
                max_seen = max(max_seen, used)
                self.check(used <= total,
                           f"并发暂存额度未突破（{used}/{total}）")
            except FileNotFoundError:
                pass  # 缓存初始化窗口
            time.sleep(0.02)
        p1.wait(timeout=15)
        p2.wait(timeout=15)
        res1, res2 = wait_result(r1), wait_result(r2)
        outcomes = {res1["outcome"], res2["outcome"]}
        self.check("quota_exceeded" in outcomes,
                   f"至少一个并发暂存收到空间不足: {outcomes}")
        self.check(max_seen <= total, f"观测峰值 {max_seen} ≤ 额度 {total}")

        # 失败作业的进程已退出且无人续租，租约过期后由恢复自动清理
        wait_lease_expiry()
        report = Cache.recover(root)
        self.check(len(report["dead_jobs_cleaned"]) >= 1,
                   f"恢复清理失败作业: {report['dead_jobs_cleaned']}")
        with Cache.open(root) as cache:
            self.check(cache.status()["total_used"] == 0,
                       "清理后总额度归零")

    # ------------------------------------------------------------------ T5
    def t5_lru_and_pin(self) -> None:
        root = self.cache_dir("t5")
        pub_quota = ALPHA + BETA + GAMMA  # 12288，恰好容纳前三组
        Cache.init_cache(root, total_quota=60_000, published_quota=pub_quota)
        with Cache.open(root) as cache:
            for gid in ("alpha", "beta", "gamma"):
                job = cache.begin(f"k-{gid}")
                for art in build_group(gid):
                    cache.put(job, art.name, art.data)
                cache.publish(job)
                time.sleep(0.01)
            # 读一下 beta，让它的最近命中时间晚于 alpha/gamma
            with cache.fetch("k-beta"):
                pass
            job = cache.begin("k-delta")
            for art in build_group("delta"):
                cache.put(job, art.name, art.data)
            info = cache.publish(job)
            self.check(info["evicted"] == ["k-alpha"],
                       f"最久未命中的 alpha 被整组回收: {info['evicted']}")
            for hit_key in ("k-beta", "k-gamma", "k-delta"):
                with cache.fetch(hit_key):
                    pass
            try:
                cache.fetch("k-alpha")
                raise AssertionError("alpha 应已被回收")
            except KeyNotFound:
                self.check(True, "被回收组读取未命中")
            st = cache.status()
            self.check(st["trash_used"] == ALPHA and st["trash_groups"] == 1,
                       "待回收正文仍计入总额度")

        # 固定 beta/gamma 后，只有 delta 可回收：
        # 先验证“无法满足额度”的失败路径（再固定 delta），再验证释放后成功
        work = self.cache_dir("t5-work")
        gate = os.path.join(work, "release")
        rf = os.path.join(work, "fetch.json")
        holder = spawn_child("slow-fetch", root, "k-beta", "beta", rf, gate)
        pin_info = wait_result(rf)
        self.check(pin_info.get("pin_id"), "读取固定已建立")
        try:
            with Cache.open(root) as cache:
                # 再固定 gamma 和 delta：已发布组全部固定，发布必然空间不足
                with cache.fetch("k-gamma") as g_pin, \
                        cache.fetch("k-delta") as d_pin:
                    job = cache.begin("k-alpha-again")
                    for art in build_group("alpha"):
                        cache.put(job, art.name, art.data)
                    try:
                        cache.publish(job)
                        raise AssertionError("应当空间不足")
                    except QuotaExceeded:
                        self.check(True, "可回收组均被固定 -> 空间不足")
                    # 失败后三个已发布组全部可读
                    for key in ("k-beta", "k-gamma", "k-delta"):
                        with cache.fetch(key):
                            pass
                    self.check(True, "发布失败后原有结果全部可读")
                    cache.abandon(job)
        finally:
            touch(gate)
            holder.wait(timeout=15)
        end = wait_result(rf)
        self.check(end.get("reread_ok"), "固定持有期间正文始终完整可读")

        # 固定全部释放后：新组可以正常发布（按 LRU 回收，不再有固定保护）
        with Cache.open(root) as cache:
            job = cache.begin("k-alpha-again2")
            for art in build_group("alpha"):
                cache.put(job, art.name, art.data)
            info = cache.publish(job)
            self.check(info["size"] == ALPHA,
                       f"释放后发布成功，回收顺序: {info['evicted']}")
            with cache.fetch("k-alpha-again2") as reader:
                self.check(
                    reader.read("target/app.bin")
                    == build_group("alpha")[0].data,
                    "新发布组内容完整",
                )

    # ------------------------------------------------------------------ T6
    def t6_total_full(self) -> None:
        root = self.cache_dir("t6")
        # 已发布额度 8192；总额度 12288
        Cache.init_cache(root, total_quota=ALPHA + BETA + GAMMA,
                         published_quota=BETA * 2)
        with Cache.open(root) as cache:
            job = cache.begin("k-alpha")
            for art in build_group("alpha"):
                cache.put(job, art.name, art.data)
            cache.publish(job)  # alpha 进 published
            job = cache.begin("k-beta")
            for art in build_group("beta"):
                cache.put(job, art.name, art.data)
            # beta 发布需腾位：alpha 被 LRU 回收进 trash
            info = cache.publish(job)
            self.check(info["evicted"] == ["k-alpha"],
                       "发布 beta 时回收 alpha")
            # 此刻 trash 6144 + published 4096 = 10240
            job = cache.begin("k-gamma")
            cache.put(job, "target/gamma.bin", build_group("gamma")[0].data)
            st = cache.status()
            self.check(st["total_used"] == ALPHA + BETA + GAMMA,
                       "暂存+待清理+已发布全部计入总额度")
            # 总额度已满，但发布只需满足已发布额度：4096+2048 ≤ 8192
            info = cache.publish(job)
            self.check(info["evicted"] == [], "总额度满仍可发布（无需新回收）")
            with cache.fetch("k-gamma"):
                pass
            # 新暂存没有总额度空间
            job2 = cache.begin("k-delta")
            try:
                cache.put(job2, "target/delta.bin",
                          build_group("delta")[0].data)
                raise AssertionError("应当空间不足")
            except QuotaExceeded:
                self.check(True, "总额度满 -> 新暂存明确返回空间不足")
            cache.abandon(job2)
            # 回收待清理正文后腾出总额度
            purged = cache.purge_trash()
            self.check(len(purged) == 1, f"待回收组被物理清理: {purged}")
            job3 = cache.begin("k-delta")
            for art in build_group("delta"):
                cache.put(job3, art.name, art.data)
            cache.publish(job3)
            self.check(True, "清理待回收后新组可暂存并发布")

    # ------------------------------------------------------------------ T7
    def t7_kill_stager(self) -> None:
        root = self.cache_dir("t7")
        work = self.cache_dir("t7-work")
        Cache.init_cache(root, total_quota=200_000, published_quota=200_000)
        # 先发布一个可读组（让后面的死固定有对象），避免恢复点被其它操作打乱
        with Cache.open(root) as cache:
            job = cache.begin("k-pin")
            for art in build_group("delta"):
                cache.put(job, art.name, art.data)
            cache.publish(job)
        # 存活的暂存作业
        live_gate = os.path.join(work, "stop-live")
        live_res = os.path.join(work, "live.json")
        live = spawn_child("slow-stager", root, "k-live", "gamma",
                           live_res, live_gate, "--job-id", "live-job",
                           "--alive-seconds", "45")
        wait_result(live_res)
        # 被 SIGKILL 的暂存作业
        dead_gate = os.path.join(work, "stop-dead")
        dead_res = os.path.join(work, "dead.json")
        dead = spawn_child("slow-stager", root, "k-dead", "beta",
                           dead_res, dead_gate, "--job-id", "dead-job",
                           "--alive-seconds", "45")
        wait_result(dead_res)
        time.sleep(0.1)
        dead.kill()  # SIGKILL，来不及做任何清理
        dead.wait(timeout=10)
        self.check(dead.poll() is not None and dead.returncode != 0,
                   "暂存进程已被 SIGKILL")
        # 再杀掉一个持读取固定的进程，验证死固定清理
        rf = os.path.join(work, "pin.json")
        gate = os.path.join(work, "pin-release")
        pin_proc = spawn_child("slow-fetch", root, "k-pin", "delta", rf, gate)
        wait_result(rf)
        pin_proc.kill()
        pin_proc.wait(timeout=10)
        # 死者无法续租，租约到期后下一次恢复即可确定性回收
        wait_lease_expiry()
        report = Cache.recover(root)
        self.check("dead-job" in " ".join(report["dead_jobs_cleaned"]),
                   f"死亡暂存作业被清理: {report['dead_jobs_cleaned']}")
        self.check(bool(report["dead_pins_released"]),
                   f"死亡读取固定被释放: {report['dead_pins_released']}")
        with Cache.open(root) as cache:
            st = cache.status()
            ids = [j["job_id"] for j in st["jobs"]]
            self.check("live-job" in ids and "dead-job" not in ids,
                       f"存活作业保留、死亡作业清除: {ids}")
            live_job = next(j for j in st["jobs"] if j["job_id"] == "live-job")
            self.check(live_job["size"] == GAMMA, "存活作业的暂存正文保留")
            self.check(not st["pins"], "pins 目录已清空")
            for key in ("k-live", "k-dead"):
                try:
                    cache.fetch(key)
                    raise AssertionError("未发布内容必须不可读")
                except KeyNotFound:
                    pass
            self.check(True, "未发布暂存对外仍不可读")
            with cache.fetch("k-pin"):
                self.check(True, "已发布组在恢复后照常可读")
        touch(live_gate)
        live.wait(timeout=15)

    # ------------------------------------------------------------------ T8
    def t8_publish_crash(self) -> None:
        root = self.cache_dir("t8")
        work = self.cache_dir("t8-work")
        Cache.init_cache(root, total_quota=200_000, published_quota=200_000)

        # 场景 A：rename 之前被 kill -> 回滚，无残留、可重新发布
        res = os.path.join(work, "crash1.json")
        proc = spawn_child("publish-crash", root, "k-crash", "delta", res,
                           "--job-id", "crash-job-1",
                           "--hook", "before_rename",
                           env={"BUILDCACHE_CRASH_HOOK": "before_rename"})
        proc.wait(timeout=15)
        self.check(proc.returncode == 137, "子进程在发布中途被 SIGKILL")
        wait_lease_expiry()
        report = Cache.recover(root)
        outcomes = [x.get("outcome") for x in report["publishing_resolved"]]
        self.check("rolled_back" in outcomes,
                   f"未完成发布确定性回滚: {report['publishing_resolved']}")
        with Cache.open(root) as cache:
            st = cache.status()
            self.check(not st["jobs"] and st["trash_groups"] == 0,
                       "回滚后无暂存、无待清理残留")
            try:
                cache.fetch("k-crash")
                raise AssertionError("回滚后不应可读")
            except KeyNotFound:
                self.check(True, "回滚后读取未命中")
            job = cache.begin("k-crash")
            for art in build_group("delta"):
                cache.put(job, art.name, art.data)
            cache.publish(job)
            with cache.fetch("k-crash") as reader:
                self.check(
                    reader.read("target/delta.bin")
                    == build_group("delta")[0].data,
                    "回滚后同键可重新发布并读取",
                )

        # 场景 B：rename 之后被 kill -> 前滚，新组可读
        root2 = self.cache_dir("t8b")
        Cache.init_cache(root2, total_quota=200_000, published_quota=200_000)
        res2 = os.path.join(work, "crash2.json")
        proc2 = spawn_child("publish-crash", root2, "k-crash2", "gamma", res2,
                            "--job-id", "crash-job-2",
                            "--hook", "after_rename",
                            env={"BUILDCACHE_CRASH_HOOK": "after_rename"})
        proc2.wait(timeout=15)
        self.check(proc2.returncode == 137, "子进程在 rename 后被 SIGKILL")
        wait_lease_expiry()
        report2 = Cache.recover(root2)
        outcomes2 = [x.get("outcome") for x in report2["publishing_resolved"]]
        self.check("rolled_forward" in outcomes2,
                   f"已就位的新组前滚生效: {report2['publishing_resolved']}")
        with Cache.open(root2) as cache:
            with cache.fetch("k-crash2") as reader:
                self.check(
                    reader.read("target/gamma.bin")
                    == build_group("gamma")[0].data,
                    "前滚后产物完整可读",
                )

    # ------------------------------------------------------------------ T9
    def t9_recovery_cost(self) -> None:
        root = self.cache_dir("t9")
        Cache.init_cache(root, total_quota=100_000_000,
                         published_quota=100_000_000)
        n_groups = 40
        with Cache.open(root) as cache:
            for i in range(n_groups):
                job = cache.begin(f"g-{i:02d}")
                art = build_group("gamma")[0]
                cache.put(job, art.name, art.data + f"#{i:02d}".encode())
                cache.publish(job)
        # 制造一个遗留暂存目录与遗留 trash 目录
        orphan = os.path.join(root, "staging", "orphan-dir")
        os.makedirs(orphan)
        with open(os.path.join(orphan, "blob"), "wb") as fh:
            fh.write(b"x" * 128)
        t0 = time.time()
        report = Cache.recover(root)
        first = time.time() - t0
        self.check(
            any("orphan-dir" in x for x in report["leftover_removed"]),
            f"遗留未发布正文被清理: {report['leftover_removed']}",
        )
        # 健康缓存再次恢复：报告应全空，且不随已发布组数量增长
        t0 = time.time()
        report2 = Cache.recover(root)
        second = time.time() - t0
        self.check(
            not any(report2.values()),
            f"健康已发布组零逐个检查，报告为空: {report2}",
        )
        self.check(second < 1.0, f"健康恢复耗时 {second:.3f}s < 1s")
        print(f"  · 含遗留恢复 {first:.3f}s，健康恢复 {second:.3f}s"
              f"（{n_groups} 个已发布组）")
        with Cache.open(root) as cache:
            for i in (0, 17, 39):
                with cache.fetch(f"g-{i:02d}") as reader:
                    expected = build_group("gamma")[0].data + f"#{i:02d}".encode()
                    self.check(reader.read("target/gamma.bin") == expected,
                               f"恢复后抽样组 g-{i:02d} 可读且字节一致")
        # 日志压缩：超过阈值后只保留当前 epoch
        journal_dir = os.path.join(root, "journal")
        segments = [n for n in os.listdir(journal_dir)
                    if n.startswith("journal-")]
        self.check(os.path.islink(os.path.join(journal_dir, "current")),
                   "current 符号链接存在")
        self.check(len(segments) <= 2,
                   f"快照压缩后历史段已截断，仅剩 {segments}")

    # ------------------------------------------------------------------ T10
    def t10_cli(self) -> None:
        root = self.cache_dir("t10")
        work = self.cache_dir("t10-work")

        def cli(*args: str):
            return subprocess.run(
                [sys.executable, "-I", os.path.join(REPO_ROOT, "bc.py"), *args],
                cwd=REPO_ROOT, capture_output=True, text=True,
            )

        r = cli("init", root, "--total-quota", "100KB",
                "--published-quota", "64KB")
        self.check(r.returncode == 0, f"CLI 初始化: {r.stderr}")
        r = cli("begin", root, "k-cli")
        self.check(r.returncode == 0, "CLI begin")
        job_id = r.stdout.strip()
        art = build_group("alpha")[0]
        src = os.path.join(work, "app.bin")
        with open(src, "wb") as fh:
            fh.write(art.data)
        r = cli("put", root, job_id, "target/app.bin", "--file", src)
        self.check(r.returncode == 0, f"CLI put 文件: {r.stderr}")
        r = cli("publish", root, job_id)
        self.check(r.returncode == 0, f"CLI publish: {r.stderr}")
        out = os.path.join(work, "got.bin")
        r = cli("fetch", root, "k-cli", "--name", "target/app.bin",
                "--out", out)
        self.check(r.returncode == 0, f"CLI fetch: {r.stderr}")
        with open(out, "rb") as fh:
            self.check(fh.read() == art.data, "CLI 取出的产物逐字节一致")
        r = cli("fetch", root, "missing", "--name", "x", "--out",
                os.path.join(work, "x"))
        self.check(r.returncode == 3, f"未命中退出码 3（实际 {r.returncode}）")
        r = cli("status", root)
        self.check("k-cli" in r.stdout and r.returncode == 0,
                   "CLI status 可读输出")
        r = cli("--json", "status", root)
        self.check(json.loads(r.stdout)["groups"][0]["key"] == "k-cli",
                   "CLI status --json 结构化输出")
        # 空间不足退出码 2
        small = self.cache_dir("t10-small")
        cli("init", small, "--total-quota", "1KB", "--published-quota", "1KB")
        r = cli("begin", small, "k-big")
        jb = r.stdout.strip()
        r = cli("put", small, jb, "big.bin", "--file", src)
        self.check(r.returncode == 2 and "空间不足" in r.stderr,
                   f"超额退出码 2 且提示明确: {r.stderr.strip()}")
        r = cli("recover", root)
        self.check(r.returncode == 0 and "恢复报告" in r.stdout,
                   "CLI recover 输出恢复报告")

    # ------------------------------------------------------------------ T11
    def t11_mixed_concurrency(self) -> None:
        root = self.cache_dir("t11")
        work = self.cache_dir("t11-work")
        Cache.init_cache(root, total_quota=200_000, published_quota=200_000)
        gate = os.path.join(work, "gate")
        procs, results = [], []
        # 3 个发布者（不同键），发布前统一等 gate
        for idx, gid in enumerate(("alpha", "beta", "gamma")):
            res = os.path.join(work, f"pub-{gid}.json")
            results.append(res)
            procs.append(spawn_child(
                "stage-full", root, f"k-{gid}", gid, res,
                "--gate-before-publish", gate,
            ))
        # 4 个读取者：轮询等待命中
        fetch_procs, fetch_results = [], []
        for idx, gid in enumerate(("alpha", "beta", "gamma", "delta")):
            res = os.path.join(work, f"fetch-{gid}.json")
            fetch_results.append(res)
            fetch_procs.append(spawn_child(
                "fetch", root, f"k-{gid}", gid, res,
            ))
        # 1 个长读取固定 alpha，期间重发布同键
        pin_gate = os.path.join(work, "pin-release")
        pin_res = os.path.join(work, "pin.json")
        # 先把 alpha 发布出来供固定
        with Cache.open(root) as cache:
            job = cache.begin("k-alpha")
            for a in build_group("alpha"):
                cache.put(job, a.name, a.data)
            cache.publish(job)
        pin_proc = spawn_child("slow-fetch", root, "k-alpha", "alpha",
                               pin_res, pin_gate)
        pin_info = wait_result(pin_res)
        self.check(pin_info.get("pin_id"), "混合负载下读取固定建立")

        touch(gate)  # 发布者开跑
        for p in procs:
            p.wait(timeout=20)
        pubs = [wait_result(r) for r in results]
        self.check(all(p["outcome"] == "published" for p in pubs),
                   f"并发发布全部成功: {[p['outcome'] for p in pubs]}")
        # 同键重发布 alpha，固定中的旧读者不受影响
        repub_res = os.path.join(work, "repub.json")
        repub = spawn_child("stage-full", root, "k-alpha", "alpha", repub_res)
        repub.wait(timeout=20)
        self.check(wait_result(repub_res)["outcome"] == "published",
                   "固定期间同键可重发布")
        # 读取者启动早于部分发布：轮询进程直到它们结束，miss 则重新拉起
        deadline = time.time() + 20
        for idx, gid in enumerate(("alpha", "beta", "gamma", "delta")):
            res = fetch_results[idx]
            p = fetch_procs[idx]
            p.wait(timeout=20)
            r = wait_result(res)
            if r["outcome"] == "miss" and gid != "delta":
                # 发布可能晚于首次读取，重试到命中
                ok = wait_until(
                    deadline,
                    lambda g=gid, rp=res: _retry_fetch(root, f"k-{g}", g, rp),
                )
                self.check(bool(ok), f"k-{gid} 重试后命中")
        fetches = [wait_result(r) for r in fetch_results]
        hits = {r["key"]: r["outcome"] for r in fetches}
        self.check(
            all(hits[k] == "hit" for k in ("k-alpha", "k-beta", "k-gamma")),
            f"已发布键全部命中: {hits}",
        )
        # delta 从未发布，无论重试多少次都必须是 miss
        delta_res = os.path.join(work, "delta-retry.json")
        dp = spawn_child("fetch", root, "k-delta", "delta", delta_res)
        dp.wait(timeout=15)
        self.check(wait_result(delta_res)["outcome"] == "miss",
                   "未发布键稳定未命中")
        touch(pin_gate)
        pin_proc.wait(timeout=15)
        final_pin = wait_result(pin_res)
        self.check(final_pin.get("reread_ok"),
                   "固定持有者在重发布后读到的旧组依然完整")
        with Cache.open(root) as cache:
            with cache.fetch("k-alpha") as reader:
                self.check(
                    reader.read("target/app.bin")
                    == build_group("alpha")[0].data,
                    "新读者拿到重发布后的完整组",
                )
            st = cache.status()
            self.check(not st["jobs"] and not st["pins"],
                       "全部进程结束后无作业/固定泄漏")

    # ------------------------------------------------------------------ T12
    def t12_old_move_crash(self) -> None:
        """标题场景：发布把同键旧组搬走后被 SIGKILL。

        要求：恢复后首次读写只能看到“完整新组 + 本次全部回收”；反复恢复
        幂等；崩溃前已打开旧组的多进程读者随固定进入 trash 仍能读完；
        固定中的待清理组跳过物理删除，总额度在正文真正清理后才释放。
        """
        root = self.cache_dir("t12")
        work = self.cache_dir("t12-work")
        # 配额规划（逐项核算）：
        #   初始已发布 k-main=gamma(2048, 旧组 O)、k-victim=beta(4096)、
        #   k-keep=delta(5632)，合计 11776 <= published_quota=12288；
        #   崩溃发布用 alpha(6144, 新组 N) 替换 gamma：
        #   projected = 11776 - 2048 + 6144 = 15872 > 12288；
        #   LRU 候选排除发布键 k-main，最旧的 k-victim=beta(4096) 回收后
        #   projected = 11776 <= 12288，故本次回收计划恰为 [k-victim]，
        #   同键旧组 gamma 作为 replace_old 一并进入 trash。
        pub_quota = ALPHA + BETA + GAMMA  # 12288
        Cache.init_cache(root, total_quota=200_000, published_quota=pub_quota)
        with Cache.open(root) as cache:
            for key, gid in (("k-main", "gamma"),
                             ("k-victim", "beta"),
                             ("k-keep", "delta")):
                job = cache.begin(key)
                for art in build_group(gid):
                    cache.put(job, art.name, art.data)
                cache.publish(job)
                time.sleep(0.03)  # 稳定 LRU 时间戳顺序

        # 崩溃前就打开 k-main 旧组（gamma）的多进程读者，持有读取固定
        gate = os.path.join(work, "reader-release")
        pin_res = os.path.join(work, "pin.json")
        reader = spawn_child("slow-fetch", root, "k-main", "gamma",
                             pin_res, gate)
        pin_info = wait_result(pin_res)
        self.check(bool(pin_info.get("pin_id")), "T12 旧组读者建立读取固定")
        self.check(pin_info.get("first_artifact") == "target/gamma.bin",
                   f"T12 旧读者首个正文为 gamma.bin: "
                   f"{pin_info.get('first_artifact')}")
        old_sha = pin_info.get("first_bytes_sha")

        # 崩溃发布：钩子精确落在“同键旧组已搬走、完整新组尚未改名”
        crash_res = os.path.join(work, "crash.json")
        crash = spawn_child(
            "publish-crash", root, "k-main", "alpha", crash_res,
            "--job-id", "t12-j1", "--hook", "after_old_move",
            env={"BUILDCACHE_CRASH_HOOK": "after_old_move"},
        )
        crash.wait(timeout=20)
        self.check(crash.returncode == 137,
                   f"T12 发布进程在搬走旧组后被 SIGKILL"
                   f"（rc={crash.returncode}）")

        # 崩溃现场：完整新组还在 staging；published 只剩未选中的 k-keep；
        # trash 恰有两个目录（LRU 候选 beta + 同键旧组 gamma）
        self.check(os.path.isdir(os.path.join(root, "staging", "t12-j1")),
                   "T12 崩溃瞬间完整新组仍在 staging")
        pub_now = sorted(os.listdir(os.path.join(root, "published")))
        self.check(len(pub_now) == 1 and pub_now[0].startswith("k-keep"),
                   f"T12 崩溃瞬间 published 仅余未选中组: {pub_now}")
        trash_now = sorted(os.listdir(os.path.join(root, "trash")))
        self.check(len(trash_now) == 2,
                   f"T12 崩溃瞬间 trash 已有全部回收目录: {trash_now}")

        # 第一次恢复：确定性前滚到“完整新组 + 全部回收”
        report = Cache.recover(root)
        resolved = report["publishing_resolved"]
        self.check(
            any(x.get("job_id") == "t12-j1"
                and x.get("outcome") == "rolled_forward" for x in resolved),
            f"T12 恢复前滚完整事务: {resolved}",
        )
        # 反复恢复：同一事务不得被二次处理
        rep2 = Cache.recover(root)
        rep3 = Cache.recover(root)
        self.check(rep2["publishing_resolved"] == []
                   and rep3["publishing_resolved"] == [],
                   "T12 反复恢复幂等，不重复收尾/记账")

        with Cache.open(root) as cache:
            st = cache.status()
            sizes = {g["key"]: g["size"] for g in st["groups"]}
            self.check(sizes == {"k-main": ALPHA, "k-keep": DELTA},
                       f"T12 恢复后读取可见性=完整新组+未选中组: {sizes}")
            self.check(st["published_used"] == ALPHA + DELTA,
                       f"T12 已发布额度对账 {st['published_used']}")
            self.check(st["trash_groups"] == 2
                       and st["trash_used"] == BETA + GAMMA,
                       f"T12 待清理=本次全部回收(beta+gamma): "
                       f"{st['trash_groups']}组/{st['trash_used']}B")
            self.check(st["total_used"] == ALPHA + DELTA + BETA + GAMMA,
                       f"T12 总额度（暂存+已发布+待清理）对账 "
                       f"{st['total_used']}")
            self.check(not st["jobs"], "T12 发布作业已收尾无残留")
            trash_keys = {e["orig_key"]: e["size"]
                          for e in cache.state["trash"].values()}
            self.check(trash_keys == {"k-victim": BETA, "k-main": GAMMA},
                       f"T12 trash 条目键/尺寸与回收计划一一对应: {trash_keys}")
            for entry in cache.state["trash"].values():
                mpath = os.path.join(root, entry["dir_rel"], "manifest.json")
                self.check(os.path.isfile(mpath),
                           f"T12 待清理组清单随目录完整: {entry['dir_rel']}")

        # 中断后首次读写（全新多进程）只能看到结果 B
        r_new = child_fetch(root, "k-main", "alpha",
                            os.path.join(work, "fetch-new.json"))
        self.check(r_new.get("outcome") == "hit",
                   f"T12 恢复后新组逐字节可读: {r_new.get('outcome')} "
                   f"{r_new.get('error', '')}")
        r_vic = child_fetch(root, "k-victim", "beta",
                            os.path.join(work, "fetch-victim.json"))
        self.check(r_vic.get("outcome") == "miss",
                   "T12 本次选中的 LRU 回收已生效，k-victim 未命中")
        r_keep = child_fetch(root, "k-keep", "delta",
                             os.path.join(work, "fetch-keep.json"))
        self.check(r_keep.get("outcome") == "hit",
                   "T12 未选中的 k-keep 不受影响")

        # 旧读者仍持有固定时执行清理：未固定的 k-victim 正文被物理删除，
        # 读者固定的 k-main 旧 gamma 组必须跳过
        with Cache.open(root) as cache:
            purged = cache.purge_trash()
            st = cache.status()
            self.check(len(purged) == 1 and st["trash_groups"] == 1
                       and st["trash_used"] == GAMMA,
                       f"T12 固定保护下仅清理未固定回收组: "
                       f"purged={len(purged)} trash={st['trash_groups']}/"
                       f"{st['trash_used']}")
            self.check(st["total_used"] == ALPHA + DELTA + GAMMA,
                       f"T12 总额度在 beta 正文实际清理后才释放: "
                       f"total={st['total_used']}")
            kept = next(iter(cache.state["trash"].values()))
            self.check(kept["orig_key"] == "k-main" and kept["size"] == GAMMA,
                       "T12 保留的待清理正文正是旧读者固定的同键旧组")
            kept_manifest = read_json(
                os.path.join(root, kept["dir_rel"], "manifest.json")
            )
            self.check(kept_manifest["key"] == "k-main"
                       and kept_manifest["files"][0]["name"]
                       == "target/gamma.bin",
                       "T12 保留正文清单与旧读者所持组一致")

        # 放行旧读者：它在替换/清理之后再次读取，必须仍读到完整 gamma
        touch(gate)
        reader.wait(timeout=15)
        final_pin = wait_result(pin_res)
        self.check(final_pin.get("reread_ok") is True,
                   "T12 已打开旧组的读者在替换和清理期间始终能读完")
        self.check(final_pin.get("first_bytes_sha") == old_sha,
                   "T12 旧读者重读校验和与崩溃前一致")

        # 固定释放后，剩余旧组正文才被物理清理，总额度随之降到已发布量
        with Cache.open(root) as cache:
            purged2 = cache.purge_trash()
            st = cache.status()
            self.check(len(purged2) == 1 and st["trash_groups"] == 0,
                       f"T12 读者关闭后旧组正文被清理: purged={len(purged2)}")
            self.check(st["total_used"] == ALPHA + DELTA
                       and st["published_used"] == ALPHA + DELTA,
                       f"T12 全部正文清理后总额度=已发布额度: "
                       f"total={st['total_used']}")
        Cache.recover(root)  # 清理后再恢复一次，报告仍应稳定
        r_final = child_fetch(root, "k-main", "alpha",
                              os.path.join(work, "fetch-final.json"))
        self.check(r_final.get("outcome") == "hit",
                   "T12 清理与反复恢复后当前新组依旧完整可读")

    # ------------------------------------------------------------------ T13
    def t13_recovery_order(self) -> None:
        """恢复顺序与反复恢复不得覆盖/撤掉后来成功的同键发布。

        覆盖两个强制结束点：
        A. 发布完全生效（PUBLISH_DONE 后钩子）被强杀 -> 恢复为空操作，
           之后的同键成功发布在反复恢复后仍是最新版本；
        B. 搬走旧组后被强杀，且不先恢复就由另一个多进程发布同键新版本
           （其首次 Cache.open 触发收敛）-> 之后反复恢复不得回滚/覆盖
           这个后来成功的发布（旧实现的核心丢键/撤发布缺陷）。
        """
        pub_quota = ALPHA + BETA + GAMMA  # 12288，规划同 T12

        # ---- A：发布生效后强杀 ----
        root = self.cache_dir("t13")
        work = self.cache_dir("t13-work")
        Cache.init_cache(root, total_quota=200_000, published_quota=pub_quota)
        with Cache.open(root) as cache:
            for key, gid in (("k-main", "gamma"),
                             ("k-victim", "beta"),
                             ("k-keep", "delta")):
                job = cache.begin(key)
                for art in build_group(gid):
                    cache.put(job, art.name, art.data)
                cache.publish(job)
                time.sleep(0.03)

        crash_a = spawn_child(
            "publish-crash", root, "k-main", "alpha",
            os.path.join(work, "a-crash.json"),
            "--job-id", "t13a-j1", "--hook", "after_done",
            env={"BUILDCACHE_CRASH_HOOK": "after_done"},
        )
        crash_a.wait(timeout=20)
        self.check(crash_a.returncode == 137,
                   f"T13-A 发布生效后进程被 SIGKILL（rc={crash_a.returncode}）")
        rep = {}
        for _ in range(3):
            rep = Cache.recover(root)
        self.check(rep["publishing_resolved"] == [],
                   "T13-A 已完整生效的发布无需恢复，反复恢复报告为空")
        with Cache.open(root) as cache:
            st = cache.status()
            sizes = {g["key"]: g["size"] for g in st["groups"]}
            self.check(sizes == {"k-main": ALPHA, "k-keep": DELTA},
                       f"T13-A 生效结果保留: {sizes}")
            self.check(st["trash_groups"] == 2
                       and st["trash_used"] == BETA + GAMMA,
                       f"T13-A 回收结果保留: {st['trash_groups']}/"
                       f"{st['trash_used']}")
        self.check(child_fetch(root, "k-main", "alpha",
                               os.path.join(work, "a-fetch-new.json")
                               ).get("outcome") == "hit",
                   "T13-A 生效后强杀的新组可读")
        self.check(child_fetch(root, "k-victim", "beta",
                               os.path.join(work, "a-fetch-victim.json")
                               ).get("outcome") == "miss",
                   "T13-A 同事务回收的 k-victim 保持未命中")

        # 后来的同键成功发布 J2（beta 内容，与 J1 的 alpha 可区分）
        j2_res = os.path.join(work, "a-j2.json")
        j2 = spawn_child("stage-full", root, "k-main", "beta", j2_res)
        j2.wait(timeout=20)
        j2_result = wait_result(j2_res)
        self.check(j2_result.get("outcome") == "published",
                   f"T13-A 后来的同键发布成功: {j2_result.get('outcome')} "
                   f"{j2_result.get('error', '')}")
        Cache.recover(root)
        Cache.recover(root)
        fr = child_fetch(root, "k-main", "beta",
                         os.path.join(work, "a-fetch-j2.json"))
        self.check(fr.get("outcome") == "hit",
                   "T13-A 反复恢复后后来的同键发布仍可读（未被陈旧恢复覆盖）")
        with Cache.open(root) as cache:
            st = cache.status()
            sizes = {g["key"]: g["size"] for g in st["groups"]}
            self.check(sizes == {"k-main": BETA, "k-keep": DELTA},
                       f"T13-A 最新发布拥有同键: {sizes}")
            # trash: k-victim beta + J1 旧 gamma + J1 新 alpha（被 J2 替换）
            self.check(st["trash_groups"] == 3
                       and st["trash_used"] == BETA + GAMMA + ALPHA,
                       f"T13-A 已发布/待清理口径对得上: "
                       f"{st['trash_groups']}组/{st['trash_used']}B")
            self.check(st["total_used"] == BETA + DELTA + BETA + GAMMA + ALPHA,
                       f"T13-A 总额度对账 {st['total_used']}")
            self.check(not st["jobs"] and not st["pins"],
                       "T13-A 无作业/固定泄漏")

        # ---- B：旧组搬走后崩溃，恢复前先发生后来的同键发布 ----
        root_b = self.cache_dir("t13b")
        work_b = self.cache_dir("t13b-work")
        Cache.init_cache(root_b, total_quota=200_000,
                         published_quota=pub_quota)
        with Cache.open(root_b) as cache:
            for key, gid in (("k-main", "gamma"),
                             ("k-victim", "beta"),
                             ("k-keep", "delta")):
                job = cache.begin(key)
                for art in build_group(gid):
                    cache.put(job, art.name, art.data)
                cache.publish(job)
                time.sleep(0.03)

        crash_b = spawn_child(
            "publish-crash", root_b, "k-main", "alpha",
            os.path.join(work_b, "b-crash.json"),
            "--job-id", "t13b-j1", "--hook", "after_old_move",
            env={"BUILDCACHE_CRASH_HOOK": "after_old_move"},
        )
        crash_b.wait(timeout=20)
        self.check(crash_b.returncode == 137,
                   f"T13-B 旧组搬走后强杀（rc={crash_b.returncode}）")

        # 不调用父进程恢复：J2 是独立多进程发布，其首次 Cache.open 的
        # 恢复对账会把 J1 事务幂等收敛，然后再发布同键新版本（delta）。
        jb_res = os.path.join(work_b, "b-j2.json")
        jb = spawn_child("stage-full", root_b, "k-main", "delta", jb_res)
        jb.wait(timeout=20)
        jb_result = wait_result(jb_res)
        self.check(jb_result.get("outcome") == "published",
                   f"T13-B 崩溃后后来的同键发布成功（说明收敛未破坏现场）: "
                   f"{jb_result.get('outcome')} {jb_result.get('error', '')}")

        rep_b1 = Cache.recover(root_b)
        rep_b2 = Cache.recover(root_b)
        self.check(rep_b1["publishing_resolved"] == []
                   and rep_b2["publishing_resolved"] == [],
                   "T13-B 后续反复恢复不再触及已被 J2 越过的陈旧事务")
        fr_b = child_fetch(root_b, "k-main", "delta",
                           os.path.join(work_b, "b-fetch-j2.json"))
        self.check(fr_b.get("outcome") == "hit",
                   "T13-B 后来成功的同键发布在反复恢复后完整可读")
        with Cache.open(root_b) as cache:
            st = cache.status()
            sizes = {g["key"]: g["size"] for g in st["groups"]}
            self.check(sizes == {"k-main": DELTA, "k-keep": DELTA},
                       f"T13-B 同键可见者是后来的 J2(delta): {sizes}")
            # trash: k-victim beta + J1 旧 gamma + J1 新 alpha（被 J2 替换）
            self.check(st["trash_groups"] == 3
                       and st["trash_used"] == BETA + GAMMA + ALPHA,
                       f"T13-B 回收与替换账目一致: "
                       f"{st['trash_groups']}组/{st['trash_used']}B")
            self.check(st["total_used"]
                       == DELTA + DELTA + BETA + GAMMA + ALPHA,
                       f"T13-B 总额度对账 {st['total_used']}")
            self.check(not st["jobs"] and not st["pins"],
                       "T13-B 无作业/固定泄漏")

    # ------------------------------------------------------------------ T14
    def t14_quota_and_same_key_rollback(self) -> None:
        """两级额度的崩溃/失败边界 + 同键发布提交点前崩溃保留完整旧状态。"""
        # ---- C：总额度恰好占满，完整暂存组凭原有 LRU 规则腾出已发布额度 ----
        root = self.cache_dir("t14")
        total_quota = ALPHA + BETA + GAMMA + DELTA  # 17920
        pub_quota = BETA * 2                          # 8192
        Cache.init_cache(root, total_quota=total_quota,
                         published_quota=pub_quota)
        with Cache.open(root) as cache:
            job = cache.begin("k-a")
            for art in build_group("alpha"):
                cache.put(job, art.name, art.data)
            cache.publish(job)  # alpha 6144 <= 8192

            job = cache.begin("k-b")
            for art in build_group("beta"):
                cache.put(job, art.name, art.data)
            info_b = cache.publish(job)  # 10240 > 8192 -> 回收 k-a
            self.check(info_b["evicted"] == ["k-a"],
                       f"T14-C 发布 k-b 时按 LRU 回收 k-a: {info_b['evicted']}")

            job = cache.begin("k-c")
            for art in build_group("gamma"):
                cache.put(job, art.name, art.data)
            cache.publish(job)  # published 6144，无需回收

            # 完整暂存 delta（5632），每一次 put 都卡在总额度内，
            # 暂存完成时 total_used 恰好 == total_quota（总额度满）
            job = cache.begin("k-d")
            for art in build_group("delta"):
                cache.put(job, art.name, art.data)
            st = cache.status()
            self.check(st["total_used"] == total_quota
                       and st["total_free"] == 0,
                       f"T14-C 发布前总额度已满: {st['total_used']}/"
                       f"{total_quota}")

            info = cache.publish(job)
            self.check(info["evicted"] == ["k-b"],
                       f"T14-C 满总额度下按原有 LRU 回收 k-b 后完整组发布: "
                       f"{info['evicted']}")
            st = cache.status()
            self.check(st["total_used"] == total_quota,
                       "T14-C 发布只做移动不增总量，总额度保持满")
            self.check(st["published_used"] == GAMMA + DELTA,
                       f"T14-C 已发布额度={GAMMA + DELTA}: "
                       f"{st['published_used']}")
            self.check(st["trash_used"] == ALPHA + BETA,
                       f"T14-C 待清理额度={ALPHA + BETA}: {st['trash_used']}")
            with cache.fetch("k-d") as reader:
                self.check(reader.read("target/delta.bin")
                           == build_group("delta")[0].data,
                           "T14-C 满额发布的完整新组逐字节可读")
            try:
                cache.fetch("k-b")
                raise AssertionError("k-b 应已被 LRU 回收")
            except KeyNotFound:
                self.check(True, "T14-C LRU 回收组 k-b 读取未命中")
            with cache.fetch("k-c") as reader:
                self.check(reader.read("target/gamma.bin")
                           == build_group("gamma")[0].data,
                           "T14-C 未选中的 k-c 照常完整可读")

        # ---- D：可回收组全部被读取固定 -> 空间不足，所有旧结果原样保留 ----
        root_d = self.cache_dir("t14d")
        work_d = self.cache_dir("t14d-work")
        Cache.init_cache(root_d, total_quota=200_000,
                          published_quota=ALPHA)  # 恰好容纳 k-pin=alpha
        with Cache.open(root_d) as cache:
            job = cache.begin("k-pin")
            for art in build_group("alpha"):
                cache.put(job, art.name, art.data)
            cache.publish(job)

        gate_d = os.path.join(work_d, "pin-release")
        pin_res_d = os.path.join(work_d, "pin.json")
        holder = spawn_child("slow-fetch", root_d, "k-pin", "alpha",
                             pin_res_d, gate_d)
        pin_info_d = wait_result(pin_res_d)
        self.check(bool(pin_info_d.get("pin_id")), "T14-D 固定读者已建立")
        try:
            with Cache.open(root_d) as cache:
                job = cache.begin("k-new")
                for art in build_group("beta"):
                    cache.put(job, art.name, art.data)
                pub_before = sorted(os.listdir(
                    os.path.join(root_d, "published")))
                trash_before = os.listdir(os.path.join(root_d, "trash"))
                raised = False
                try:
                    cache.publish(job)
                except QuotaExceeded:
                    raised = True
                self.check(raised,
                           "T14-D 可回收组均在固定中 -> QuotaExceeded")
                pub_after = sorted(os.listdir(
                    os.path.join(root_d, "published")))
                trash_after = os.listdir(os.path.join(root_d, "trash"))
                self.check(pub_before == pub_after
                           and trash_before == trash_after == [],
                           "T14-D 额度不足失败不移动/删除任何现有组")
                with cache.fetch("k-pin") as reader:
                    self.check(reader.read("target/app.bin")
                               == build_group("alpha")[0].data,
                               "T14-D 失败后被固定的旧组仍完整可读")
                try:
                    cache.fetch("k-new")
                    raise AssertionError("失败作业的暂存不应可读")
                except KeyNotFound:
                    self.check(True, "T14-D 失败作业暂存对外不可见")
                cache.abandon(job)
        finally:
            touch(gate_d)
            holder.wait(timeout=15)
        final_d = wait_result(pin_res_d)
        self.check(final_d.get("reread_ok") is True,
                   "T14-D 固定读者在失败发布期间始终可读")

        # ---- E：同键发布在提交点之前（旧组尚未搬走）被强杀 -> 完整旧状态 ----
        root_e = self.cache_dir("t14e")
        work_e = self.cache_dir("t14e-work")
        Cache.init_cache(root_e, total_quota=200_000,
                         published_quota=200_000)
        with Cache.open(root_e) as cache:
            job = cache.begin("k-old")
            for art in build_group("alpha"):
                cache.put(job, art.name, art.data)
            cache.publish(job)
        crash_e = spawn_child(
            "publish-crash", root_e, "k-old", "beta",
            os.path.join(work_e, "crash.json"),
            "--job-id", "t14e-j1", "--hook", "before_rename",
            env={"BUILDCACHE_CRASH_HOOK": "before_rename"},
        )
        crash_e.wait(timeout=15)
        self.check(crash_e.returncode == 137,
                   f"T14-E 提交点前强杀（rc={crash_e.returncode}）")
        wait_lease_expiry()
        rep_e = Cache.recover(root_e)
        self.check(
            any(x.get("job_id") == "t14e-j1"
                and x.get("outcome") == "rolled_back"
                for x in rep_e["publishing_resolved"]),
            f"T14-E 确定性回滚到完整旧状态: {rep_e['publishing_resolved']}",
        )
        fr_old = child_fetch(root_e, "k-old", "alpha",
                             os.path.join(work_e, "fetch-old.json"))
        self.check(fr_old.get("outcome") == "hit",
                   "T14-E 回滚后同键旧组（alpha）逐字节可读")
        with Cache.open(root_e) as cache:
            st = cache.status()
            self.check(st["trash_groups"] == 0 and not st["jobs"],
                       "T14-E 回滚后无 trash/作业残留")
        with Cache.open(root_e) as cache:
            job = cache.begin("k-old")
            for art in build_group("beta"):
                cache.put(job, art.name, art.data)
            cache.publish(job)
        fr_new = child_fetch(root_e, "k-old", "beta",
                             os.path.join(work_e, "fetch-new.json"))
        self.check(fr_new.get("outcome") == "hit",
                   "T14-E 回滚后同键可重新发布新版本并读取")


def main() -> int:
    suite = Suite()
    try:
        return suite.run()
    finally:
        shutil.rmtree(suite.tmp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

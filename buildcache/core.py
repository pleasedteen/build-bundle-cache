"""本地构建缓存核心实现。

目录布局
========

::

    <root>/
      config.json            配额配置
      lock                   全局 flock（只在临界区内持有）
      journal/               追加式操作日志（分段 + 快照）
      staging/<job_id>/      暂存正文（未发布，任何进程都读不到）
      published/<group>/     已发布产物组（manifest.json + 正文）
      trash/<trash_id>/      待回收正文（仍计入总额度，受读取固定保护）
      pins/<pin_id>.json     正在读取的组的固定标记

一致性原则
==========
* 所有状态变化先追加日志再改文件系统；SIGKILL 后重放日志 + 有限对账即可恢复。
* 已发布组只通过日志/快照重建，恢复时不逐个检查健康的已发布组。
* 全局 flock 只在临界区内持有：“查找+固定”在锁内，完整性校验在锁外，
  读取固定保证校验/读取期间该组不会被物理回收，其他组的读写不受阻塞。
* 每次进入临界区都从“最新快照 + 尾部日志”重建内存状态，
  快照压缩把尾部长度控制在阈值内，因此重建开销与缓存寿命无关。
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, BinaryIO, Dict, List, Optional

from .errors import (
    IntegrityError,
    JobNotFound,
    KeyNotFound,
    PublishConflict,
    QuotaExceeded,
)
from .journal import (
    EVICT,
    JOB_ABANDON,
    JOB_BEGIN,
    PIN_CREATE,
    PIN_RELEASE,
    PUBLISH_BEGIN,
    PUBLISH_COMMIT,
    PUBLISH_DONE,
    PUT_BEGIN,
    PUT_DONE,
    TRASH_PURGE,
    Journal,
)
from .util import (
    atomic_write_json,
    ensure_dir,
    file_lock,
    owner_alive,
    read_json,
    remove_path,
    safe_name,
    self_identity,
    sha256_hex,
)

CONFIG_NAME = "config.json"
COMPACT_THRESHOLD = 200
# 租约有效期：作业/读取固定每次被触碰都会续租，超过此时长无人续租即视为持有者已死。
# 默认 15s 以容忍正常构建步骤之间的空闲；可用环境变量覆盖（测试用短 TTL）。
LEASE_TTL = float(os.environ.get("BUILDCACHE_LEASE_TTL", "15"))


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _validate_artifact_name(name: str) -> None:
    if not name or os.path.isabs(name) or "\x00" in name:
        raise ValueError(f"非法产物名: {name!r}")
    parts = name.replace("\\", "/").split("/")
    if any(p in ("", "..") for p in parts):
        raise ValueError(f"非法产物名: {name!r}")


@dataclass
class Config:
    total_quota: int
    published_quota: int

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "Config":
        return cls(
            total_quota=int(d["total_quota"]),
            published_quota=int(d["published_quota"]),
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "total_quota": self.total_quota,
            "published_quota": self.published_quota,
        }


class GroupReader:
    """一次成功命中的读取句柄。

    持有期间对应构建键被“固定”，即使其他进程发布同键新版本或触发回收，
    本句柄看到的正文仍然完整有效。必须 :meth:`close`（或用 with 语法）。
    """

    def __init__(self, cache: "Cache", key: str, pin_id: str, group_dir: str,
                 manifest: Dict[str, Any]):
        self._cache = cache
        self.key = key
        self.pin_id = pin_id
        self._dir = group_dir
        self.manifest = manifest
        self._closed = False
        # 后台续租：daemon 线程，进程被 SIGKILL 时随之消失，租约到期自动失效
        self._renew_stop = threading.Event()
        self._renew_thread = threading.Thread(
            target=self._renew_loop, name=f"pin-renew-{pin_id[:8]}",
            daemon=True,
        )
        self._renew_thread.start()

    def _renew_loop(self) -> None:
        interval = max(1.0, LEASE_TTL / 3)
        while not self._renew_stop.wait(interval):
            try:
                self._cache._renew_pin(self.pin_id)
            except Exception:
                # 缓存关闭等情况下静默结束，读取本身仍由文件与固定语义兜底
                return

    @property
    def names(self) -> List[str]:
        return [f["name"] for f in self.manifest["files"]]

    def _current_dir(self) -> str:
        """解析固定当前指向的目录：可能在 published，也可能已随回收入 trash。"""
        return self._cache._resolve_pin_dir(self.pin_id, self._dir)

    def path(self, name: str) -> str:
        """返回正文文件的只读路径（仍在固定保护之下）。"""
        self._check_open()
        self._find(name)
        return os.path.join(self._current_dir(), name)

    def open(self, name: str) -> BinaryIO:
        return open(self.path(name), "rb")

    def read(self, name: str) -> bytes:
        with self.open(name) as fh:
            return fh.read()

    def verify(self) -> None:
        """对组内全部正文做大小 + sha256 完整性校验。"""
        group_dir = self._current_dir()
        for f in self.manifest["files"]:
            fp = os.path.join(group_dir, f["name"])
            if not os.path.isfile(fp):
                raise IntegrityError(f"产物缺失: {self.key}/{f['name']}")
            if os.path.getsize(fp) != f["size"]:
                raise IntegrityError(f"产物长度不符: {self.key}/{f['name']}")
            if sha256_file(fp) != f["sha256"]:
                raise IntegrityError(f"校验和不匹配: {self.key}/{f['name']}")

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._renew_stop.set()
        try:
            self._renew_thread.join(timeout=2.0)
        except RuntimeError:
            pass
        self._cache._release_pin(self.pin_id)

    def __enter__(self) -> "GroupReader":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def _check_open(self) -> None:
        if self._closed:
            raise IntegrityError("读取句柄已关闭")

    def _find(self, name: str) -> Dict[str, Any]:
        for f in self.manifest["files"]:
            if f["name"] == name:
                return f
        raise KeyNotFound(f"组内不存在该产物: {name}")


class Cache:
    """多进程共享的本地构建缓存。

    用法::

        with Cache.open("/path/to/cache") as cache:
            job = cache.begin("build-key")
            cache.put(job, "target/app.bin", data)
            cache.publish(job)
            with cache.fetch("build-key") as reader:
                reader.read("target/app.bin")
    """

    # ---------------------------------------------------------------- 生命周期
    def __init__(self, root: str):
        self.root = os.path.abspath(root)
        self.journal = Journal(self.root)
        self.config: Optional[Config] = None
        self.state: Dict[str, Any] = {}
        self._last_recover_report: Dict[str, Any] = {}
        self._tail_len = 0
        self._closed = False
        self._journal_ready = False

    @classmethod
    def init_cache(cls, root: str, total_quota: int,
                   published_quota: int) -> "Cache":
        """初始化一个全新缓存。"""
        if published_quota > total_quota:
            raise ValueError("已发布额度不能大于总额度")
        if total_quota <= 0:
            raise ValueError("总额度必须为正数")
        ensure_dir(root)
        cache = cls(root)
        for sub in ("staging", "published", "trash", "pins", "journal"):
            ensure_dir(os.path.join(root, sub))
        cfg = Config(total_quota, published_quota)
        atomic_write_json(os.path.join(root, CONFIG_NAME), cfg.to_dict())
        cache.config = cfg
        with cache._locked():
            cache.journal.init_new()
            cache._journal_ready = True
            cache._refresh_state()
        return cache

    @classmethod
    @contextmanager
    def open(cls, root: str):
        """打开缓存，进入时自动做一次崩溃恢复（reconcile）。

        同一个 open 会话内可以多次进入临界区（每次都从日志刷新状态），
        但恢复对账只在会话开始时执行一次——它属于“进程启动”语义，
        不能在会话中途清理本进程仍在进行的暂存作业。
        """
        cache = cls(root)
        cfg_path = os.path.join(root, CONFIG_NAME)
        if not os.path.isfile(cfg_path):
            raise FileNotFoundError(f"缓存未初始化: {root}")
        cache.config = Config.from_dict(read_json(cfg_path))
        with cache._locked():
            cache.journal.open_existing()
            cache._journal_ready = True
            cache._refresh_state()
            cache._last_recover_report = cache._reconcile()
        try:
            yield cache
        finally:
            cache._closed = True

    @classmethod
    def recover(cls, root: str) -> Dict[str, Any]:
        """打开缓存并返回恢复报告（供运维入口/测试使用）。"""
        with cls.open(root) as cache:
            return dict(cache._last_recover_report)

    def close(self) -> None:
        self._closed = True

    @contextmanager
    def _locked(self):
        """全局排他临界区：进入时刷新状态，退出即放锁。"""
        if self._closed:
            raise RuntimeError("缓存已关闭")
        with file_lock(os.path.join(self.root, "lock")):
            # 其他进程可能写过日志，每次进入都从最新快照+尾部重建
            if self._journal_ready:
                self._refresh_state()
            yield

    def _refresh_state(self) -> None:
        snap = self.journal.latest_snapshot()
        if snap is None:
            raise FileNotFoundError("日志缺少快照，缓存已损坏")
        self.state = self._replay(snap["state"], snap["tail"])
        self._tail_len = len(snap["tail"])
        # 汇总额度不依赖历史增量，每次装载后按当前结构权威重算，
        # 避免快照里的旧 total_used 在跨进程刷新后失真
        self.state["total_used"] = self._current_total()

    # ------------------------------------------------------------- 状态装载恢复
    @staticmethod
    def _replay(state: Dict[str, Any], tail: List[Dict[str, Any]]) -> Dict[str, Any]:
        """从快照状态出发，顺序重放快照之后的日志记录。"""
        st = json.loads(json.dumps(state))  # 深拷贝
        for rec in tail:
            op, p = rec["op"], rec["payload"]
            if op == JOB_BEGIN:
                st["jobs"][p["job_id"]] = {
                    "key": p["key"],
                    "pid": p["pid"],
                    "starttime": p.get("starttime", 0),
                    "lease_until": p.get("lease_until", 0.0),
                    "stage_dir_rel": p["stage_dir_rel"],
                    "size": 0,
                    "state": "staging",
                    "files": [],
                    "pending": [],
                }
            elif op == PUT_BEGIN:
                job = st["jobs"].get(p["job_id"])
                if job is not None:
                    job["pending"].append(p["name"])
            elif op == PUT_DONE:
                job = st["jobs"].get(p["job_id"])
                if job is not None and p["name"] in job["pending"]:
                    job["pending"].remove(p["name"])
                    job["files"] = [
                        f for f in job["files"] if f["name"] != p["name"]
                    ]
                    job["files"].append(
                        {"name": p["name"], "size": p["size"], "sha256": p["sha256"]}
                    )
                    job["size"] = sum(f["size"] for f in job["files"])
            elif op == JOB_ABANDON:
                st["jobs"].pop(p["job_id"], None)
            elif op == PUBLISH_BEGIN:
                job = st["jobs"].get(p["job_id"])
                if job is not None:
                    job["state"] = "publishing"
                    job["publish"] = p
            elif op == PUBLISH_COMMIT:
                # 原子提交点：整条事务（完整新组 + 全部选中回收）一次性
                # 作用到重放状态。文件系统的滞后由 _reconcile 幂等收敛。
                Cache._apply_commit_state(st, p)
            elif op == PUBLISH_DONE:
                st["published"][p["key"]] = {
                    "dir_rel": p["dir_rel"],
                    "size": p["size"],
                    "manifest": p["manifest"],
                }
                st["jobs"].pop(p["job_id"], None)
            elif op == EVICT:
                if p.get("rollback"):
                    # 回滚记录：把条目从 trash 移除（恢复为 published 的动作
                    # 由对账流程配合文件 rename 完成，这里只维护日志状态）
                    st["trash"].pop(p["trash_id"], None)
                    continue
                st["published"].pop(p["key"], None)
                st["trash"][p["trash_id"]] = {
                    "dir_rel": p["dir_rel"],
                    "size": p["size"],
                    "orig_key": p["orig_key"],
                    "evicted_at": p["evicted_at"],
                }
                # 固定指针跟随被回收的组移动到 trash
                if p.get("pinned_dir_rel"):
                    for pin in st["pins"].values():
                        if pin["key"] == p["key"]:
                            pin["group_dir_rel"] = p["pinned_dir_rel"]
            elif op == TRASH_PURGE:
                st["trash"].pop(p["trash_id"], None)
            elif op == PIN_CREATE:
                st["pins"][p["pin_id"]] = {
                    "key": p["key"],
                    "pid": p["pid"],
                    "starttime": p.get("starttime", 0),
                    "lease_until": p.get("lease_until", 0.0),
                    "group_dir_rel": p.get("group_dir_rel", ""),
                }
            elif op == PIN_RELEASE:
                st["pins"].pop(p["pin_id"], None)
            elif op == "hit":
                entry = st["published"].get(p["key"])
                if entry is not None:
                    entry["manifest"]["last_hit"] = p["ts"]
            elif op == "lease_renew":
                if p["kind"] == "job":
                    job = st["jobs"].get(p["id"])
                    if job is not None:
                        job["lease_until"] = p["until"]
                else:
                    pin = st["pins"].get(p["id"])
                    if pin is not None:
                        pin["lease_until"] = p["until"]
        return st

    @staticmethod
    def _apply_commit_state(st: Dict[str, Any], txn: Dict[str, Any]) -> None:
        """把一个已提交的发布事务原子应用到状态字典。

        事务载荷 ``txn`` 由 :meth:`Cache.publish` 在提交点写入日志，包含：

        * ``dir_rel/size/manifest``：完整新组的最终位置与清单；
        * ``moves``：本次选中的全部整组回收（LRU 候选 + 同键旧组替换），
          每项含 ``key/from_rel/to_rel/trash_id/size/evicted_at``。

        应用顺序必须是“先全部回收（含同键旧组移出 published），再放新组”，
        这样同键替换不会被自己的回收动作删掉。固定指针随被移动的组跟随到
        trash，已打开旧组的读者据此继续读完。
        """
        key = txn["key"]
        for mv in txn.get("moves", []):
            st["published"].pop(mv["key"], None)
            st["trash"][mv["trash_id"]] = {
                "dir_rel": mv["to_rel"],
                "size": mv["size"],
                "orig_key": mv["key"],
                "evicted_at": mv["evicted_at"],
            }
            for pin in st["pins"].values():
                if pin["key"] == mv["key"]:
                    pin["group_dir_rel"] = mv["to_rel"]
        st["published"][key] = {
            "dir_rel": txn["dir_rel"],
            "size": txn["size"],
            "manifest": txn["manifest"],
        }
        job = st["jobs"].get(txn["job_id"])
        if job is not None:
            job["state"] = "publishing"
            job["commit"] = txn
            job["publish"] = txn

    def _abs(self, rel: str) -> str:
        return os.path.join(self.root, rel)

    def _reconcile(self) -> Dict[str, Any]:
        """日志重放后的有限对账：只处理未完成操作与遗留正文。

        健康的已发布组不做任何逐个检查。
        """
        report = {
            "dead_jobs_cleaned": [],
            "publishing_resolved": [],
            "dead_pins_released": [],
            "leftover_removed": [],
            "trash_purged_missing": [],
        }
        st = self.state
        now = time.time()

        # 1) 失效的读取固定：租约过期（持有者被强杀，无法续租/显式释放）
        for pin_id, pin in list(st["pins"].items()):
            if not self._lease_live(pin, now):
                self._release_pin_locked(pin_id)
                report["dead_pins_released"].append(pin_id)

        # 2) 暂存作业 / 发布事务：
        #    - 带 PUBLISH_COMMIT 的发布事务：提交点已落日志，结果唯一确定为
        #      “完整新组 + 全部回收”，持有全局锁时不存在仍在执行的发布者
        #      （活进程持锁，本临界区根本进不来），因此无需等租约，直接把
        #      文件系统幂等收敛到该结果并补 PUBLISH_DONE；
        #    - 仅 PUBLISH_BEGIN（提交点前/撕裂）的旧路径：按租约与目录探测
        #      前滚或回滚；
        #    - 普通暂存作业：租约过期清理，存活作业清理半截写入。
        for job_id, job in list(st["jobs"].items()):
            stage_dir = self._abs(job["stage_dir_rel"])
            if job["state"] == "publishing" and job.get("commit"):
                self._converge_committed_txn(job_id, job, job["commit"], report)
                continue
            if not self._lease_live(job, now):
                if job["state"] == "publishing":
                    self._resolve_crashed_publish(job_id, job, report)
                else:
                    remove_path(stage_dir)
                    st["jobs"].pop(job_id, None)
                    self.journal.append(JOB_ABANDON, {"job_id": job_id})
                    report["dead_jobs_cleaned"].append(job_id)
            else:
                for name in list(job.get("pending", [])):
                    remove_path(os.path.join(stage_dir, name))
                job["pending"] = []

        # 3) 遗留的暂存目录（日志里已不存在对应作业）
        staging_root = os.path.join(self.root, "staging")
        known_stage = {
            self._abs(j["stage_dir_rel"]) for j in st["jobs"].values()
        }
        if os.path.isdir(staging_root):
            for name in os.listdir(staging_root):
                p = os.path.join(staging_root, name)
                if p not in known_stage:
                    remove_path(p)
                    report["leftover_removed"].append(os.path.join("staging", name))

        # 4) 待回收区：日志与文件系统双向对账（数量只与未完成操作有关）
        for trash_id, entry in list(st["trash"].items()):
            if not os.path.isdir(self._abs(entry["dir_rel"])):
                st["trash"].pop(trash_id, None)
                self.journal.append(TRASH_PURGE, {"trash_id": trash_id})
                report["trash_purged_missing"].append(trash_id)
        trash_root = os.path.join(self.root, "trash")
        known_trash = {
            self._abs(e["dir_rel"]) for e in st["trash"].values()
        }
        if os.path.isdir(trash_root):
            for name in os.listdir(trash_root):
                p = os.path.join(trash_root, name)
                if p not in known_trash:
                    remove_path(p)
                    report["leftover_removed"].append(os.path.join("trash", name))

        # 5) 重算额度口径（暂存 + 已发布 + 待清理，全部计入总额度）
        total = sum(self._job_bytes(j) for j in st["jobs"].values())
        total += sum(e["size"] for e in st["published"].values())
        total += sum(e["size"] for e in st["trash"].values())
        st["total_used"] = total
        return report

    def _converge_pending_committed(self) -> None:
        """在已持全局锁的操作入口，收敛所有“已提交但未收尾”的发布事务。

        正常流程中 ``Cache.open`` 的恢复已经做过这件事；这里再兜底，覆盖
        长生命周期会话内、其他进程崩溃后本会话直接发起发布/读取的顺序。
        """
        report = {
            "dead_jobs_cleaned": [],
            "publishing_resolved": [],
            "dead_pins_released": [],
            "leftover_removed": [],
            "trash_purged_missing": [],
        }
        for job_id, job in list(self.state["jobs"].items()):
            if job["state"] == "publishing" and job.get("commit"):
                self._converge_committed_txn(
                    job_id, job, job["commit"], report
                )

    def _sync_pin_marker(self, key: str, group_dir_rel: str) -> None:
        """让 pins/<id>.json 标记与日志重建出的固定指针保持一致。

        核心读取路径以日志/状态为准（GroupReader 每次解析都重新刷新状态），
        这里同步落盘标记只是保证运维对账与外部观察到的指针一致。
        """
        for pin_id, pin in self.state["pins"].items():
            if pin["key"] != key or pin.get("group_dir_rel") != group_dir_rel:
                continue
            pin_file = os.path.join(self.root, "pins", f"{pin_id}.json")
            if os.path.isfile(pin_file):
                atomic_write_json(pin_file, pin)

    def _converge_committed_txn(self, job_id: str, job: Dict[str, Any],
                                txn: Dict[str, Any],
                                report: Dict[str, Any]) -> None:
        """把一个已提交发布事务的文件系统幂等收敛到提交时确定的结果 B。

        无论进程死在“提交日志后、任一 rename 前 / 部分回收后 / 旧组搬走后 /
        新组改名后”，本方法都只做可重入的 rename 补齐，最后恰好追加一条
        PUBLISH_DONE；反复恢复不会重复移动、重复记账。

         fencing：若同键已有另一个更新的成功发布拥有 ``published[key]``
        （其 manifest.job_id 不同），本陈旧事务绝不能覆盖它；只补齐自己
        计划内的回收，然后用 JOB_ABANDON 关闭自己的作业记录。
        """
        key = txn["key"]
        new_rel = txn["dir_rel"]
        new_dir = self._abs(new_rel)
        stage_dir = self._abs(job["stage_dir_rel"])

        owner = self.state["published"].get(key)
        superseded = (
            owner is not None
            and owner.get("dir_rel") != new_rel
            and owner.get("manifest", {}).get("job_id") != job_id
        )

        # 1) 补齐本次选中的全部整组回收（每个移动是一次原子 rename；
        #    目标已存在说明上一次恢复/发布已完成，直接跳过）。
        for mv in txn.get("moves", []):
            src = self._abs(mv["from_rel"])
            dst = self._abs(mv["to_rel"])
            if os.path.isdir(dst):
                pass
            elif os.path.exists(src):
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                os.replace(src, dst)
            self._sync_pin_marker(mv["key"], mv["to_rel"])

        # 2) 补齐完整新组的目录级原子改名（清单已在暂存目录内）。
        new_in_place = os.path.isfile(os.path.join(new_dir, "manifest.json"))
        if not new_in_place and os.path.isfile(
            os.path.join(stage_dir, "manifest.json")
        ):
            os.makedirs(os.path.dirname(new_dir), exist_ok=True)
            os.replace(stage_dir, new_dir)
            new_in_place = True

        # 3) 同键已被更新的成功发布占据：不覆盖、不回滚别人的结果。
        if superseded:
            remove_path(stage_dir)
            self.state["jobs"].pop(job_id, None)
            self.state["total_used"] = self._current_total()
            self.journal.append(JOB_ABANDON, {"job_id": job_id})
            report["publishing_resolved"].append(
                {"job_id": job_id, "key": key, "outcome": "superseded"}
            )
            return

        # 4) 正常前滚收尾：状态与提交记录一致，关闭作业并写提交完成记录。
        remove_path(stage_dir)  # 改名成功后已不存在；残留空目录/半成品兜底
        self.state["published"][key] = {
            "dir_rel": new_rel,
            "size": txn["size"],
            "manifest": txn["manifest"],
        }
        self.state["jobs"].pop(job_id, None)
        self.state["total_used"] = self._current_total()
        self.journal.append(
            PUBLISH_DONE,
            {
                "job_id": job_id,
                "key": key,
                "dir_rel": new_rel,
                "size": txn["size"],
                "manifest": txn["manifest"],
            },
        )
        report["publishing_resolved"].append(
            {"job_id": job_id, "key": key, "outcome": "rolled_forward",
             "recovered": True}
        )

    def _resolve_crashed_publish(self, job_id: str, job: Dict[str, Any],
                                 report: Dict[str, Any]) -> None:
        """处理发布生效前被 SIGKILL 的作业：前滚或回滚，二选一确定性收尾。"""
        info = job["publish"]
        new_dir = self._abs(info["dir_rel"])
        old_rel = info.get("old_dir_rel")
        old_dir = self._abs(old_rel) if old_rel else None
        stage_dir = self._abs(job["stage_dir_rel"])
        key = info["key"]

        manifest_ok = os.path.isfile(os.path.join(new_dir, "manifest.json"))
        if manifest_ok:
            # 前滚：新组已就位，补完替换与日志
            if key in self.state["published"]:
                self._move_to_trash(key, self.state["published"][key])
            self.state["published"][key] = {
                "dir_rel": info["dir_rel"],
                "size": info["size"],
                "manifest": info["manifest"],
            }
            remove_path(stage_dir)
            self.state["jobs"].pop(job_id, None)
            self.journal.append(
                PUBLISH_DONE,
                {
                    "job_id": job_id,
                    "key": key,
                    "dir_rel": info["dir_rel"],
                    "size": info["size"],
                    "manifest": info["manifest"],
                },
            )
            report["publishing_resolved"].append(
                {"job_id": job_id, "key": key, "outcome": "rolled_forward"}
            )
        else:
            # 回滚：新组未就位，恢复旧组（若已被搬走）、清理暂存。
            # 注意旧组被搬走后其状态条目 dir_rel 是 trash/<id>，而
            # info["old_dir_rel"] 是原 published 路径，不能直接相等匹配；
            # 用“原路径是否仍在 + 该键最近回收的 trash 组”兜底定位。
            self._restore_legacy_old_group(key, old_rel)
            remove_path(new_dir)
            remove_path(stage_dir)
            self.state["jobs"].pop(job_id, None)
            self.state["total_used"] = self._current_total()
            self.journal.append(JOB_ABANDON, {"job_id": job_id})
            report["publishing_resolved"].append(
                {"job_id": job_id, "key": key, "outcome": "rolled_back"}
            )

    def _restore_legacy_old_group(self, key: str,
                                  old_rel: Optional[str]) -> None:
        """旧协议回滚时把同键旧组恢复到原 published 路径（幂等）。"""
        if not old_rel:
            return
        old_dir = self._abs(old_rel)
        if os.path.isfile(os.path.join(old_dir, "manifest.json")):
            return  # 旧组仍在原位，完整旧状态未被破坏
        candidates = [
            (tid, entry)
            for tid, entry in self.state["trash"].items()
            if entry.get("orig_key") == key
            and os.path.isdir(self._abs(entry["dir_rel"]))
        ]
        if not candidates:
            return  # 旧组不在 trash（可能已被外部清理），无东西可恢复
        tid, entry = max(candidates, key=lambda kv: kv[1].get("evicted_at", 0))
        os.makedirs(os.path.dirname(old_dir), exist_ok=True)
        os.replace(self._abs(entry["dir_rel"]), old_dir)
        self.state["trash"].pop(tid, None)
        self.state["published"][key] = {
            "dir_rel": old_rel,
            "size": entry["size"],
            "manifest": read_json(os.path.join(old_dir, "manifest.json")),
        }
        self.journal.append(
            EVICT,
            {
                "key": key,
                "trash_id": tid,
                "dir_rel": entry["dir_rel"],
                "size": entry["size"],
                "orig_key": key,
                "evicted_at": entry["evicted_at"],
                "rollback": True,
            },
        )

    def _find_trash_of(self, dir_rel: Optional[str]):
        if not dir_rel:
            return None
        for tid, entry in self.state["trash"].items():
            if entry["dir_rel"] == dir_rel:
                return tid, entry
        return None

    # --------------------------------------------------------------- 暂存作业
    def begin(self, key: str, job_id: Optional[str] = None) -> str:
        """开始一个暂存作业，返回作业 id。"""
        with self._locked():
            if job_id is None:
                job_id = uuid.uuid4().hex
            if job_id in self.state["jobs"]:
                raise PublishConflict(f"作业 id 已存在: {job_id}")
            stage_rel = os.path.join("staging", job_id)
            ensure_dir(self._abs(stage_rel))
            identity = self_identity()
            lease_until = time.time() + LEASE_TTL
            self.journal.append(
                JOB_BEGIN,
                {
                    "job_id": job_id,
                    "key": key,
                    "pid": identity["pid"],
                    "starttime": identity["starttime"],
                    "lease_until": lease_until,
                    "stage_dir_rel": stage_rel,
                },
            )
            self.state["jobs"][job_id] = {
                "key": key,
                "pid": identity["pid"],
                "starttime": identity["starttime"],
                "lease_until": lease_until,
                "stage_dir_rel": stage_rel,
                "size": 0,
                "state": "staging",
                "files": [],
                "pending": [],
            }
            self._maybe_compact()
            return job_id

    def put(self, job_id: str, name: str, data: bytes) -> None:
        """暂存一个正文产物（字节），超额时抛 :class:`QuotaExceeded`。"""
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("data 必须是 bytes")
        _validate_artifact_name(name)
        with self._locked():
            job = self._require_job(job_id)
            self._renew_job(job_id, job)
            data = bytes(data)
            size = len(data)
            self._check_total_quota(job, name, size)
            stage_dir = self._abs(job["stage_dir_rel"])
            dest = os.path.join(stage_dir, name)
            ensure_dir(os.path.dirname(dest) or stage_dir)
            self.journal.append(
                PUT_BEGIN, {"job_id": job_id, "name": name, "size": size}
            )
            job["pending"].append(name)
            from .util import atomic_write_bytes

            atomic_write_bytes(dest, data)
            digest = sha256_hex(data)
            self._replace_file_meta(job, name, size, digest)
            job["pending"].remove(name)
            self.journal.append(
                PUT_DONE,
                {"job_id": job_id, "name": name, "size": size, "sha256": digest},
            )
            job["size"] = sum(f["size"] for f in job["files"])
            self.state["total_used"] = self._current_total()
            self._maybe_compact()

    def put_file(self, job_id: str, name: str, src_path: str) -> None:
        """暂存一个正文产物（流式拷贝本地文件，适合大文件）。"""
        _validate_artifact_name(name)
        with self._locked():
            job = self._require_job(job_id)
            self._renew_job(job_id, job)
            size = os.path.getsize(src_path)
            self._check_total_quota(job, name, size)
            stage_dir = self._abs(job["stage_dir_rel"])
            dest = os.path.join(stage_dir, name)
            ensure_dir(os.path.dirname(dest) or stage_dir)
            self.journal.append(
                PUT_BEGIN, {"job_id": job_id, "name": name, "size": size}
            )
            job["pending"].append(name)
            h = hashlib.sha256()
            fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=os.path.dirname(dest))
            try:
                with os.fdopen(fd, "wb") as out, open(src_path, "rb") as inp:
                    for chunk in iter(lambda: inp.read(1 << 20), b""):
                        out.write(chunk)
                        h.update(chunk)
                    out.flush()
                    os.fsync(out.fileno())
                os.replace(tmp, dest)
            except BaseException:
                remove_path(tmp)
                raise
            digest = h.hexdigest()
            self._replace_file_meta(job, name, size, digest)
            job["pending"].remove(name)
            self.journal.append(
                PUT_DONE,
                {"job_id": job_id, "name": name, "size": size, "sha256": digest},
            )
            job["size"] = sum(f["size"] for f in job["files"])
            self.state["total_used"] = self._current_total()
            self._maybe_compact()

    def abandon(self, job_id: str) -> None:
        """作业主动放弃：删除暂存，绝不影响已发布结果。"""
        with self._locked():
            job = self._require_job(job_id)
            self._renew_job(job_id, job)
            if job["state"] != "staging":
                raise PublishConflict("作业正在发布，无法放弃")
            remove_path(self._abs(job["stage_dir_rel"]))
            self.state["jobs"].pop(job_id, None)
            self.state["total_used"] = self._current_total()
            self.journal.append(JOB_ABANDON, {"job_id": job_id})
            self._maybe_compact()

    # ------------------------------------------------------------------- 发布
    def publish(self, job_id: str) -> Dict[str, Any]:
        """整组发布。空间不足时不动任何现有结果并抛 :class:`QuotaExceeded`。"""
        with self._locked():
            # 兜底收敛其他进程崩溃后遗留的已提交事务（正常 open 恢复已做过）
            self._converge_pending_committed()
            job = self._require_job(job_id)
            self._renew_job(job_id, job)
            if job["state"] != "staging":
                raise PublishConflict("作业已在发布流程中")
            if not job["files"]:
                raise PublishConflict("空作业不能发布")
            key = job["key"]
            now = time.time()
            manifest = {
                "key": key,
                "job_id": job_id,
                "published_at": now,
                "last_hit": now,  # 新组从发布时间起算最久未命中
                "files": sorted(job["files"], key=lambda f: f["name"]),
            }
            stage_dir = self._abs(job["stage_dir_rel"])

            # 清单先落到暂存目录并随目录一起原子改名（清单是元数据，
            # 不计入正文额度；额度只按正文文件长度计算）
            manifest_path = os.path.join(stage_dir, "manifest.json")
            atomic_write_json(manifest_path, manifest)
            size = job["size"]
            old = self.state["published"].get(key)
            old_size = old["size"] if old else 0

            # ---- 纯模拟：只做规划，不改任何东西，不够就直接失败 ----
            projected = self._published_used() - old_size + size
            evict_plan: List[str] = []
            if projected > self.config.published_quota:
                pinned = self._pinned_keys()
                candidates = [
                    k for k in self._lru_order()
                    if k != key and k not in pinned
                ]
                for cand in candidates:
                    if projected <= self.config.published_quota:
                        break
                    evict_plan.append(cand)
                    projected -= self.state["published"][cand]["size"]
                if projected > self.config.published_quota:
                    raise QuotaExceeded(
                        "已发布额度不足，且可回收组都在读取固定中或总量仍不够"
                    )

            group_name = f"{safe_name(key)}-{uuid.uuid4().hex[:12]}"
            dir_rel = os.path.join("published", group_name)
            new_dir = self._abs(dir_rel)

            begin_payload = {
                "job_id": job_id,
                "key": key,
                "size": size,
                "dir_rel": dir_rel,
                "old_dir_rel": old["dir_rel"] if old else None,
                "manifest": manifest,
            }
            self.journal.append(PUBLISH_BEGIN, begin_payload)
            job["state"] = "publishing"
            job["publish"] = begin_payload

            # 提交点之前的崩溃钩子：此刻尚未做任何文件系统移动，恢复走
            # 回滚/清理，完整旧状态原样保留（T8 场景 A 依赖此点）。
            self._crash_hook("before_rename", "before_commit", "before_move")

            # ---- 构造本次事务的完整回收计划（预分配 trash id/路径）----
            moves: List[Dict[str, Any]] = []
            evicted_at = time.time()
            for cand in evict_plan:
                entry = self.state["published"][cand]
                trash_id = uuid.uuid4().hex
                moves.append({
                    "kind": "evict",
                    "key": cand,
                    "from_rel": entry["dir_rel"],
                    "trash_id": trash_id,
                    "to_rel": os.path.join("trash", trash_id),
                    "size": entry["size"],
                    "evicted_at": evicted_at,
                })
            old_move: Optional[Dict[str, Any]] = None
            if old is not None and os.path.isdir(self._abs(old["dir_rel"])):
                trash_id = uuid.uuid4().hex
                old_move = {
                    "kind": "replace_old",
                    "key": key,
                    "from_rel": old["dir_rel"],
                    "trash_id": trash_id,
                    "to_rel": os.path.join("trash", trash_id),
                    "size": old["size"],
                    "evicted_at": evicted_at,
                }
                moves.append(old_move)

            # ---- 原子提交点：完整新组 + 全部回收一次性入日志 ----
            txn: Dict[str, Any] = {
                "job_id": job_id,
                "key": key,
                "size": size,
                "dir_rel": dir_rel,
                "stage_dir_rel": job["stage_dir_rel"],
                "manifest": manifest,
                "moves": moves,
            }
            self.journal.append(PUBLISH_COMMIT, txn)
            # 逻辑状态立即切换到结果 B（与其他进程重放该记录完全一致）；
            # 文件系统随后按同一计划收敛，崩溃后恢复做同样的幂等补齐。
            Cache._apply_commit_state(self.state, txn)
            self._crash_hook("after_commit", "commit_done")

            # ---- 按计划执行文件系统移动：LRU 回收在前，同键旧组最后 ----
            for mv in moves:
                if mv["kind"] == "evict":
                    self._execute_txn_move(mv)
            if old_move is not None:
                self._execute_txn_move(old_move)
                # 标题场景：旧组（含可能正被读取固定的旧组）已搬进 trash，
                # 新组尚未改名；此时被强杀，恢复必须确定性前滚到完整结果 B。
                self._crash_hook(
                    "after_old_move", "after_old_moved",
                    "after_move_old", "old_group_moved",
                    "after_replace_old",
                )

            os.makedirs(os.path.dirname(new_dir), exist_ok=True)
            os.replace(stage_dir, new_dir)

            # 新组已就位、PUBLISH_DONE 未写：在这里被 SIGKILL，
            # 恢复依据 PUBLISH_COMMIT 幂等前滚（T8 场景 B 依赖此点）。
            self._crash_hook("after_rename", "after_new_rename")

            # 状态已由 _apply_commit_state 切到结果 B，这里只关闭作业并
            # 写完成记录；重复执行/恢复都不会再移动或重复记账。
            self.state["jobs"].pop(job_id, None)
            self.state["total_used"] = self._current_total()
            self.journal.append(
                PUBLISH_DONE,
                {
                    "job_id": job_id,
                    "key": key,
                    "dir_rel": dir_rel,
                    "size": size,
                    "manifest": manifest,
                },
            )
            # 发布已完整生效（DONE 已 fsync）后被强杀：恢复应是空操作，
            # 反复恢复结果保持稳定。
            self._crash_hook(
                "after_done", "after_publish", "publish_done",
                "after_publish_done", "published",
            )
            self._maybe_compact()
            return {
                "key": key,
                "size": size,
                "evicted": evict_plan,
                "replaced": old is not None,
                "dir_rel": dir_rel,
            }

    def _execute_txn_move(self, mv: Dict[str, Any]) -> None:
        """执行提交计划中的一次整组 rename，并同步读取固定指针标记。

        状态（published/trash/pins）已在提交点由 ``_apply_commit_state``
        切换，这里只负责文件系统与 pin 标记文件，保证崩溃后可重入。
        """
        src = self._abs(mv["from_rel"])
        dst = self._abs(mv["to_rel"])
        if not os.path.isdir(dst):
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            os.replace(src, dst)
        self._sync_pin_marker(mv["key"], mv["to_rel"])

    def _crash_hook(self, *points: str) -> None:
        """测试钩子：BUILDCACHE_CRASH_HOOK 命中任一推进点时模拟 SIGKILL。"""
        if os.environ.get("BUILDCACHE_CRASH_HOOK") in points:
            os._exit(137)

    # ------------------------------------------------------------------- 读取
    def fetch(self, key: str) -> GroupReader:
        """命中返回 :class:`GroupReader`，未命中抛 :class:`KeyNotFound`。

        查找与固定在全局锁内完成，完整性校验在锁外执行；
        校验失败按未命中处理并立即释放固定。
        """
        with self._locked():
            self._converge_pending_committed()
            entry = self.state["published"].get(key)
            if entry is None:
                raise KeyNotFound(f"未命中: {key}")
            group_dir = self._abs(entry["dir_rel"])
            manifest_copy = json.loads(json.dumps(entry["manifest"]))
            pin_id = uuid.uuid4().hex
            pin_path = os.path.join(self.root, "pins", f"{pin_id}.json")
            identity = self_identity()
            lease_until = time.time() + LEASE_TTL
            group_dir_rel = entry["dir_rel"]
            atomic_write_json(
                pin_path,
                {
                    "pin_id": pin_id,
                    "key": key,
                    "pid": identity["pid"],
                    "starttime": identity["starttime"],
                    "lease_until": lease_until,
                    "group_dir_rel": group_dir_rel,
                },
            )
            self.journal.append(
                PIN_CREATE,
                {
                    "pin_id": pin_id,
                    "key": key,
                    "pid": identity["pid"],
                    "starttime": identity["starttime"],
                    "lease_until": lease_until,
                    "group_dir_rel": group_dir_rel,
                },
            )
            self.state["pins"][pin_id] = {
                "key": key,
                "pid": identity["pid"],
                "starttime": identity["starttime"],
                "lease_until": lease_until,
                "group_dir_rel": group_dir_rel,
            }

        reader = GroupReader(self, key, pin_id, group_dir, manifest_copy)
        try:
            reader.verify()  # 锁外校验，固定保护正文不被物理回收
        except IntegrityError:
            reader.close()
            raise
        with self._locked():
            now = time.time()
            current = self.state["published"].get(key)
            if current is not None:
                current["manifest"]["last_hit"] = now
                atomic_write_json(
                    os.path.join(self._abs(current["dir_rel"]), "manifest.json"),
                    current["manifest"],
                )
            reader.manifest["last_hit"] = now
            self.journal.append("hit", {"key": key, "ts": now})
            self._maybe_compact()
        return reader

    def _release_pin(self, pin_id: str) -> None:
        with self._locked():
            self._release_pin_locked(pin_id)

    def _resolve_pin_dir(self, pin_id: str, fallback_dir: str) -> str:
        """在锁内查询固定当前指向的目录（供 GroupReader 动态跟随）。"""
        with self._locked():
            pin = self.state["pins"].get(pin_id)
            if pin is None:
                return fallback_dir
            rel = pin.get("group_dir_rel")
            if not rel:
                return fallback_dir
            return self._abs(rel)

    def _release_pin_locked(self, pin_id: str) -> None:
        if self.state["pins"].pop(pin_id, None) is not None:
            remove_path(os.path.join(self.root, "pins", f"{pin_id}.json"))
            self.journal.append(PIN_RELEASE, {"pin_id": pin_id})

    # ------------------------------------------------------------- 回收与维护
    def _move_to_trash(self, key: str, entry: Dict[str, Any]) -> str:
        trash_id = uuid.uuid4().hex
        trash_rel = os.path.join("trash", trash_id)
        src = self._abs(entry["dir_rel"])
        dst = self._abs(trash_rel)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        os.replace(src, dst)
        self.state["published"].pop(key, None)
        self.state["trash"][trash_id] = {
            "dir_rel": trash_rel,
            "size": entry["size"],
            "orig_key": key,
            "evicted_at": time.time(),
        }
        # 该键若正被读取，让固定指针跟随到 trash 新路径；
        # purge_trash 会跳过 orig_key 仍被固定的待回收组
        for pin_id, pin in self.state["pins"].items():
            if pin["key"] != key:
                continue
            pin["group_dir_rel"] = trash_rel
            pin_file = os.path.join(self.root, "pins", f"{pin_id}.json")
            if os.path.isfile(pin_file):
                atomic_write_json(pin_file, pin)
        self.journal.append(
            EVICT,
            {
                "key": key,
                "trash_id": trash_id,
                "dir_rel": trash_rel,
                "size": entry["size"],
                "orig_key": key,
                "evicted_at": self.state["trash"][trash_id]["evicted_at"],
                "pinned_dir_rel": trash_rel
                if any(p["key"] == key for p in self.state["pins"].values())
                else None,
            },
        )
        return trash_id

    def purge_trash(self) -> List[str]:
        """主动清理待回收正文（跳过仍被读取固定的原组），返回清理掉的 id。"""
        with self._locked():
            pinned = self._pinned_keys()
            purged = []
            order = sorted(
                self.state["trash"].items(), key=lambda kv: kv[1]["evicted_at"]
            )
            for trash_id, entry in order:
                if entry["orig_key"] in pinned:
                    continue
                remove_path(self._abs(entry["dir_rel"]))
                self.state["trash"].pop(trash_id, None)
                self.journal.append(TRASH_PURGE, {"trash_id": trash_id})
                purged.append(trash_id)
            self.state["total_used"] = self._current_total()
            self._maybe_compact()
            return purged

    def gc(self) -> Dict[str, Any]:
        """运维入口：强制做一次恢复对账，再尽量清理待回收正文。"""
        with self._locked():
            self._refresh_state()
            report = self._reconcile()
            pinned = self._pinned_keys()
            purged = []
            for trash_id, entry in sorted(
                self.state["trash"].items(), key=lambda kv: kv[1]["evicted_at"]
            ):
                if entry["orig_key"] in pinned:
                    continue
                remove_path(self._abs(entry["dir_rel"]))
                self.state["trash"].pop(trash_id, None)
                self.journal.append(TRASH_PURGE, {"trash_id": trash_id})
                purged.append(trash_id)
            self.state["total_used"] = self._current_total()
            report["purged"] = purged
            self._maybe_compact()
            return report

    def compact(self) -> None:
        """把当前完整状态压缩成快照，截断历史日志。"""
        self.journal.compact(self._snapshot_state())
        self._tail_len = 0
        self._refresh_state()

    def status(self) -> Dict[str, Any]:
        with self._locked():
            st = self.state
            return {
                "root": self.root,
                "total_quota": self.config.total_quota,
                "published_quota": self.config.published_quota,
                "total_used": st["total_used"],
                "total_free": self.config.total_quota - st["total_used"],
                "published_used": self._published_used(),
                "staging_used": sum(
                    self._job_bytes(j) for j in st["jobs"].values()
                ),
                "trash_used": sum(e["size"] for e in st["trash"].values()),
                "jobs": [
                    {
                        "job_id": jid,
                        "key": j["key"],
                        "pid": j["pid"],
                        "size": j["size"],
                        "state": j["state"],
                    }
                    for jid, j in sorted(st["jobs"].items())
                ],
                "groups": [
                    {
                        "key": k,
                        "size": e["size"],
                        "last_hit": e["manifest"]["last_hit"],
                        "published_at": e["manifest"]["published_at"],
                        "pinned": k in self._pinned_keys(),
                    }
                    for k, e in sorted(st["published"].items())
                ],
                "trash_groups": len(st["trash"]),
                "pins": list(st["pins"].values()),
            }

    # ------------------------------------------------------------------ 辅助
    def _snapshot_state(self) -> Dict[str, Any]:
        st = self.state
        return {
            "jobs": json.loads(json.dumps(st["jobs"])),
            "published": json.loads(json.dumps(st["published"])),
            "trash": json.loads(json.dumps(st["trash"])),
            "pins": json.loads(json.dumps(st["pins"])),
            "total_used": st["total_used"],
        }

    def _maybe_compact(self) -> None:
        self._tail_len = getattr(self, "_tail_len", 0) + 1
        if self._tail_len >= COMPACT_THRESHOLD:
            self.compact()

    def _require_job(self, job_id: str) -> Dict[str, Any]:
        job = self.state["jobs"].get(job_id)
        if job is None:
            raise JobNotFound(f"作业不存在或已结束: {job_id}")
        return job

    @staticmethod
    def _lease_live(holder: Dict[str, Any], now: Optional[float] = None) -> bool:
        """租约存活判定。

        新记录带 lease_until：未过期即存活（多进程接力时由操作方续租）。
        老记录没有该字段时退化为 pid + 启动时间判定。
        """
        now = time.time() if now is None else now
        lease_until = holder.get("lease_until", 0.0)
        if lease_until:
            return lease_until > now
        return owner_alive(holder.get("pid", -1), holder.get("starttime", 0))

    def _renew_job(self, job_id: str, job: Dict[str, Any]) -> None:
        until = time.time() + LEASE_TTL
        job["lease_until"] = until
        self.journal.append(
            "lease_renew",
            {"kind": "job", "id": job_id, "until": until},
        )

    def _renew_pin(self, pin_id: str) -> None:
        pin = self.state["pins"].get(pin_id)
        if pin is None:
            return
        until = time.time() + LEASE_TTL
        pin["lease_until"] = until
        self.journal.append(
            "lease_renew", {"kind": "pin", "id": pin_id, "until": until}
        )

    @contextmanager
    def keepalive_job(self, job_id: str):
        """长寿命暂存作业的后台续租上下文。

        构建器在“生成一部分产物后等待外部条件”期间用它保持作业存活；
        daemon 线程随进程消失，被 SIGKILL 时续租自动停止，租约到期后
        恢复流程即可安全清理。
        """
        stop = threading.Event()

        def loop() -> None:
            interval = max(1.0, LEASE_TTL / 3)
            while not stop.wait(interval):
                try:
                    with self._locked():
                        job = self.state["jobs"].get(job_id)
                        if job is None or job["state"] != "staging":
                            return
                        self._renew_job(job_id, job)
                except Exception:
                    return

        thread = threading.Thread(
            target=loop, name=f"job-keepalive-{job_id[:8]}", daemon=True
        )
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join(timeout=2.0)

    def _check_total_quota(self, job: Dict[str, Any], name: str,
                           size: int) -> None:
        existing = next(
            (f["size"] for f in job["files"] if f["name"] == name), 0
        )
        projected = self.state["total_used"] - existing + size
        if projected > self.config.total_quota:
            raise QuotaExceeded(
                f"正文总额度不足: 需要 {size}B，"
                f"上限 {self.config.total_quota}B，已用 "
                f"{self.state['total_used']}B（暂存与待清理均计入）"
            )

    @staticmethod
    def _replace_file_meta(job: Dict[str, Any], name: str, size: int,
                           digest: str) -> None:
        job["files"] = [f for f in job["files"] if f["name"] != name]
        job["files"].append({"name": name, "size": size, "sha256": digest})

    def _job_bytes(self, job: Dict[str, Any]) -> int:
        """作业正文计入总额度的字节数。

        已提交（PUBLISH_COMMIT 已落日志）的发布事务中，新组正文已由
        published 条目代表、被回收旧组已由 trash 条目代表，作业自身的
        暂存尺寸不能再计一次（物理上是同一份文件）。
        """
        return 0 if job.get("commit") else job["size"]

    def _current_total(self) -> int:
        st = self.state
        return (
            sum(self._job_bytes(j) for j in st["jobs"].values())
            + sum(e["size"] for e in st["published"].values())
            + sum(e["size"] for e in st["trash"].values())
        )

    def _published_used(self) -> int:
        return sum(e["size"] for e in self.state["published"].values())

    def _pinned_keys(self) -> set:
        return {p["key"] for p in self.state["pins"].values()}

    def _lru_order(self) -> List[str]:
        """最久未成功命中优先；并列时按发布时间、键名确定顺序。"""
        return [
            k
            for k, _ in sorted(
                self.state["published"].items(),
                key=lambda kv: (
                    kv[1]["manifest"]["last_hit"],
                    kv[1]["manifest"]["published_at"],
                    kv[0],
                ),
            )
        ]

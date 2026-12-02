"""追加式操作日志（journal）。

设计要点
--------
* 所有改变缓存状态的操作先写日志再落盘，进程被 SIGKILL 后重放日志即可恢复。
* 日志按 epoch 分段：``journal-NNNNNN.jsonl``，``current`` 符号链接指向最新段。
* 压缩（compaction）时把当前完整状态写成一条快照记录，然后新开一个 epoch；
  旧段文件不再被引用，可安全删除。恢复时从最新快照开始重放，开销只跟
  “快照之后未完成的操作”有关，而不会随缓存总寿命线性增长。
"""
from __future__ import annotations

import glob
import json
import os
from typing import Any, Dict, List, Optional

from .util import ensure_dir, remove_path

SNAPSHOT = "snapshot"
JOB_BEGIN = "job_begin"
JOB_ABANDON = "job_abandon"
PUT_BEGIN = "put_begin"
PUT_DONE = "put_done"
PUBLISH_BEGIN = "publish_begin"
# PUBLISH_COMMIT 是发布事务的原子提交点：载荷携带“完整新组 + 本次选中的
# 全部回收（含预分配的 trash id 与源/目标路径）”。该记录 fsync 后，
# 事务的逻辑结果就唯一确定为“新组与全部回收一起生效”，恢复只需把文件系统
# 幂等地收敛到该结果，不再靠探测目录猜前滚/回滚。
PUBLISH_COMMIT = "publish_commit"
PUBLISH_DONE = "publish_done"
EVICT = "evict"
TRASH_PURGE = "trash_purge"
PIN_CREATE = "pin_create"
PIN_RELEASE = "pin_release"


class Journal:
    """管理日志段的追加与重放。"""

    def __init__(self, root: str):
        self.root = root
        self.dir = os.path.join(root, "journal")
        self.current_link = os.path.join(self.dir, "current")
        self.epoch = 0
        self.seq = 0
        ensure_dir(self.dir)

    # ------------------------------------------------------------------ 路径
    def segment_path(self, epoch: int) -> str:
        return os.path.join(self.dir, f"journal-{epoch:06d}.jsonl")

    def _current_path(self) -> str:
        """每次都通过符号链接解析，compaction 切换 epoch 后不会再写旧段。"""
        try:
            target = os.readlink(self.current_link)
        except OSError:
            target = self.segment_path(self.epoch)
        if not os.path.isabs(target):
            target = os.path.join(self.dir, target)
        return target

    # ------------------------------------------------------------------ 初始化
    def init_new(self) -> None:
        """全新缓存：建立第 0 段并写入空快照。"""
        self.epoch = 0
        self.seq = 0
        path = self.segment_path(0)
        ensure_dir(os.path.dirname(path))
        with open(path, "wb"):
            pass
        self.append(SNAPSHOT, {"state": self._empty_snapshot()})
        self._switch_link(0)

    def open_existing(self) -> None:
        """打开已有缓存，定位最新 epoch 与最大序列号。"""
        segments = sorted(
            os.path.basename(p)
            for p in glob.glob(os.path.join(self.dir, "journal-*.jsonl"))
        )
        if not segments:
            raise FileNotFoundError("journal segments missing")
        self.epoch = max(int(name.split("-")[1].split(".")[0]) for name in segments)
        self._repair_torn_tail(self.segment_path(self.epoch))
        # 压缩可能在“新快照段已写、current 链接尚未切换”时被强杀：
        # 最新快照在 max epoch 段里，把链接重新指过去，保证恢复后的追加
        # 落在含最新快照的段（否则新记录会落在被新快照重置的旧段尾部）。
        try:
            target = os.readlink(self.current_link)
            if not os.path.isabs(target):
                target = os.path.join(self.dir, target)
            if os.path.normpath(target) != os.path.normpath(
                self.segment_path(self.epoch)
            ):
                self._switch_link(self.epoch)
        except OSError:
            self._switch_link(self.epoch)
        last_seq = 0
        for rec in self.iter_records():
            last_seq = max(last_seq, rec.get("seq", 0))
        self.seq = last_seq

    @staticmethod
    def _repair_torn_tail(path: str) -> None:
        """截断/补全被 SIGKILL 撕裂的末尾追加记录。

        追加是“写一行 + flush + fsync”，若进程在写盘中途被强杀，段尾可能
        留下半条 JSON（且没有换行）。不修复的话，下一条追加会与残行拼成
        无法解析的一行，导致之后的记录全部重放失败。完整的末行（含换行）
        不受影响。
        """
        try:
            with open(path, "rb") as fh:
                data = fh.read()
        except FileNotFoundError:
            return
        if not data or data.endswith(b"\n"):
            return
        last_nl = data.rfind(b"\n")
        tail = data[last_nl + 1:]
        valid = False
        try:
            json.loads(tail.decode("utf-8"))
            valid = True
        except (ValueError, UnicodeDecodeError):
            valid = False
        with open(path, "r+b") as fh:
            if valid:
                fh.write(b"\n")
            else:
                fh.truncate(last_nl + 1)
            fh.flush()
            os.fsync(fh.fileno())

    # ------------------------------------------------------------------ 写入
    def append(self, op: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """追加一条记录并 fsync，返回写入的完整记录。"""
        self.seq += 1
        record = {"seq": self.seq, "op": op, "payload": payload}
        line = (json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n").encode(
            "utf-8"
        )
        with open(self._current_path(), "ab") as fh:
            fh.write(line)
            fh.flush()
            os.fsync(fh.fileno())
        return record

    def _switch_link(self, epoch: int) -> None:
        target = os.path.basename(self.segment_path(epoch))
        tmp_link = os.path.join(self.dir, ".current.tmp")
        try:
            remove_path(tmp_link)
        except OSError:
            pass
        os.symlink(target, tmp_link)
        os.replace(tmp_link, self.current_link)

    # ------------------------------------------------------------------ 读取
    def iter_records(self):
        """按时间顺序遍历所有仍被引用的段（新段可能不连续）。"""
        epochs = sorted(
            int(os.path.basename(p).split("-")[1].split(".")[0])
            for p in glob.glob(os.path.join(self.dir, "journal-*.jsonl"))
        )
        for epoch in epochs:
            path = self.segment_path(epoch)
            if not os.path.exists(path):
                continue
            with open(path, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        yield json.loads(line)
                    except json.JSONDecodeError:
                        # 撕裂的尾部记录（open_existing 通常已修复）：
                        # 其后不可能再有完整记录，停止重放本段。
                        return

    def latest_snapshot(self) -> Optional[Dict[str, Any]]:
        """找到最新快照及其之后的全部记录。"""
        snapshot: Optional[Dict[str, Any]] = None
        tail: List[Dict[str, Any]] = []
        for rec in self.iter_records():
            if rec["op"] == SNAPSHOT:
                snapshot = rec
                tail = []
            elif snapshot is not None:
                tail.append(rec)
        if snapshot is None:
            return None
        return {"state": snapshot["payload"]["state"], "tail": tail}

    # ------------------------------------------------------------------ 压缩
    def compact(self, snapshot_state: Dict[str, Any]) -> None:
        """把完整状态写成快照并切换到新 epoch，删除旧段。

        调用方必须持有全局锁，因此不会与 append 并发。
        """
        new_epoch = self.epoch + 1
        new_path = self.segment_path(new_epoch)
        with open(new_path, "wb") as fh:
            rec = {
                "seq": self.seq + 1,
                "op": SNAPSHOT,
                "payload": {"state": snapshot_state},
            }
            fh.write(
                (json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n").encode(
                    "utf-8"
                )
            )
            fh.flush()
            os.fsync(fh.fileno())
        self.seq += 1
        old_epochs = [e for e in range(0, new_epoch)]
        self._switch_link(new_epoch)
        self.epoch = new_epoch
        for epoch in old_epochs:
            remove_path(self.segment_path(epoch))

    @staticmethod
    def _empty_snapshot() -> Dict[str, Any]:
        return {
            "jobs": {},
            "published": {},
            "trash": {},
            "pins": {},
            "total_used": 0,
        }

"""通用工具函数：原子写入、锁、校验和、存活检测。"""
from __future__ import annotations

import errno
import fcntl
import hashlib
import os
import re
import tempfile
from contextlib import contextmanager
from typing import Iterator

_SAFE_NAME = re.compile(r"[^A-Za-z0-9._-]+")


def safe_name(name: str) -> str:
    """把任意构建键转成适合做目录名的安全字符串。

    原始键仍完整保存在清单里，目录名只用于落盘隔离。
    """
    name = name.strip().replace("/", "_").replace(os.sep, "_")
    cleaned = _SAFE_NAME.sub("_", name).strip("._-")
    return cleaned or "key"


def atomic_write_bytes(path: str, data: bytes, fsync: bool = True) -> None:
    """同目录临时文件 + rename 的原子写入。"""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            if fsync:
                fh.flush()
                os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


def atomic_write_json(path: str, obj) -> None:
    import json

    atomic_write_bytes(
        path, (json.dumps(obj, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
    )


def read_json(path: str):
    import json

    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def remove_path(path: str) -> None:
    """删除文件或整棵目录树，目标不存在视为成功。"""
    import shutil

    if os.path.isdir(path) and not os.path.islink(path):
        shutil.rmtree(path, ignore_errors=True)
    else:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass


def directory_size(path: str) -> int:
    """目录内所有普通文件的字节数之和。"""
    total = 0
    for root, _dirs, files in os.walk(path):
        for fname in files:
            fp = os.path.join(root, fname)
            try:
                total += os.path.getsize(fp)
            except OSError:
                pass
    return total


@contextmanager
def file_lock(path: str, exclusive: bool = True) -> Iterator[None]:
    """基于 flock 的跨进程锁（同进程内不可重入）。"""
    ensure_dir(os.path.dirname(path) or ".")
    fh = open(path, "a+b")
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        yield
    finally:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        finally:
            fh.close()


def process_alive(pid: int) -> bool:
    """探测 pid 是否仍存活（Linux: kill 信号 0）。"""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # 进程存在但无权发信号，也算存活
        return True
    except OSError as exc:
        if exc.errno == errno.EPERM:
            return True
        return False
    return True


def proc_starttime(pid: int) -> int:
    """读取进程在系统启动后的启动滴答数（/proc/<pid>/stat 第 22 列）。

    拿不到（非 Linux 或进程已退出）时返回 0。和 pid 组合可以区分
    “同一个 pid 被新进程复用”的情况。
    """
    try:
        with open(f"/proc/{pid}/stat", "r", encoding="ascii") as fh:
            content = fh.read()
    except OSError:
        return 0
    # comm 里可能含空格和括号，按最后一个 ')' 切分
    rest = content[content.rfind(")") + 2:].split()
    # rest[0] 是 state，starttime 是原 stat 的第 22 列 -> rest 索引 19
    try:
        return int(rest[19])
    except (IndexError, ValueError):
        return 0


def owner_alive(pid: int, starttime: int) -> bool:
    """判断作业/固定的持有进程是否仍存活。

    记录了 starttime 时同时校验启动时间，避免 pid 被复用后误判存活；
    starttime 为 0 的老记录退化为仅检查 pid。
    """
    if pid <= 0:
        return False
    if not process_alive(pid):
        return False
    if starttime:
        return proc_starttime(pid) == starttime
    return True


def self_identity() -> dict:
    pid = os.getpid()
    return {"pid": pid, "starttime": proc_starttime(pid)}

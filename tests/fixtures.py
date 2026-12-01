"""自带的产物夹具（fixture）。

夹具内容完全确定性：同一组 id 永远生成同样的字节与 sha256，
便于在多进程测试里做逐字节比对和篡改检测。

也可以直接把夹具物化到磁盘::

    python -I tests/fixtures.py materialize ./fixture-out
"""
from __future__ import annotations

import json
import os
import sys
from dataclasses import dataclass
from typing import Dict, List

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from buildcache.util import ensure_dir, sha256_hex  # noqa: E402

# 每组夹具的正文设计（名字, 字节数）。刻意做出不同大小，
# 方便构造“总额度已满但回收后可发布”的场景。
FIXTURE_SPECS = {
    "alpha": [("target/app.bin", 4096), ("debug/app.debug", 2048)],
    "beta": [("target/lib.bin", 3072), ("debug/lib.debug", 1024)],
    "gamma": [("target/gamma.bin", 2048)],
    "delta": [("target/delta.bin", 5120), ("meta/symbols.txt", 512)],
}

PATTERN = b"buildcache-fixture-"


@dataclass
class Artifact:
    name: str
    data: bytes

    @property
    def size(self) -> int:
        return len(self.data)

    @property
    def sha256(self) -> str:
        return sha256_hex(self.data)


def _fill(group_id: str, name: str, size: int) -> bytes:
    seed = f"{group_id}|{name}|".encode("utf-8")
    out = bytearray()
    i = 0
    while len(out) < size:
        out.extend(seed)
        out.extend(PATTERN)
        out.extend(str(i).encode("ascii"))
        out.append(0)
        i += 1
    return bytes(out[:size])


def build_group(group_id: str) -> List[Artifact]:
    if group_id not in FIXTURE_SPECS:
        raise KeyError(f"未知夹具组: {group_id}")
    return [
        Artifact(name, _fill(group_id, name, size))
        for name, size in FIXTURE_SPECS[group_id]
    ]


def group_size(group_id: str) -> int:
    return sum(a.size for a in build_group(group_id))


def manifest(group_id: str) -> List[Dict[str, int | str]]:
    return [
        {"name": a.name, "size": a.size, "sha256": a.sha256}
        for a in build_group(group_id)
    ]


def materialize(directory: str) -> Dict[str, str]:
    """把全部夹具组物化到 directory/<group>/ 下，返回组->目录映射。"""
    ensure_dir(directory)
    index: Dict[str, str] = {}
    for group_id in FIXTURE_SPECS:
        gdir = os.path.join(directory, group_id)
        ensure_dir(gdir)
        for art in build_group(group_id):
            path = os.path.join(gdir, art.name)
            ensure_dir(os.path.dirname(path))
            with open(path, "wb") as fh:
                fh.write(art.data)
        with open(os.path.join(gdir, "fixture-manifest.json"), "w",
                  encoding="utf-8") as fh:
            json.dump(manifest(group_id), fh, ensure_ascii=False, indent=2)
        index[group_id] = gdir
    return index


def _main(argv=None) -> int:
    import argparse

    p = argparse.ArgumentParser(description="物化构建缓存测试夹具")
    p.add_argument("out")
    args = p.parse_args(argv)
    index = materialize(args.out)
    print(json.dumps({"groups": index, "specs": FIXTURE_SPECS},
                     ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())

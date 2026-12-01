"""多进程共享的本地构建缓存。

公开接口::

    from buildcache import Cache, QuotaExceeded, KeyNotFound, IntegrityError
"""
from .core import Cache, Config, GroupReader
from .errors import (
    BuildCacheError,
    IntegrityError,
    JobNotFound,
    KeyNotFound,
    PublishConflict,
    QuotaExceeded,
)

__all__ = [
    "Cache",
    "Config",
    "GroupReader",
    "BuildCacheError",
    "IntegrityError",
    "JobNotFound",
    "KeyNotFound",
    "PublishConflict",
    "QuotaExceeded",
]

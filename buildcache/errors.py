"""构建缓存的异常类型。"""


class BuildCacheError(Exception):
    """所有缓存异常的基类。"""


class CacheNotFound(BuildCacheError):
    """缓存目录尚未初始化。"""


class JobNotFound(BuildCacheError):
    """引用了不存在（或已结束）的暂存作业。"""


class KeyNotFound(BuildCacheError):
    """读取未命中：没有已发布的同名构建键。"""


class IntegrityError(BuildCacheError):
    """产物完整性校验失败（校验和不匹配或文件缺失）。"""


class QuotaExceeded(BuildCacheError):
    """正文总额度不足，明确表示空间不够。"""


class PublishConflict(BuildCacheError):
    """作业已经发布或放弃，不能再次发布。"""

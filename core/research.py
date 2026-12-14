"""研究分析正式入口。

底层实现仍在 ``core.shadow``，并非可删除的空壳；新代码统一从本入口导入。
"""
from core.shadow import (
    ResearchStore,
    config_hash,
    current_code_version,
    new_candidate_id,
    new_discovery_id,
    research_stamp_loop,
)

__all__ = [
    "ResearchStore",
    "config_hash",
    "current_code_version",
    "new_candidate_id",
    "new_discovery_id",
    "research_stamp_loop",
]

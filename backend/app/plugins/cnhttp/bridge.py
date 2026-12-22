"""cnhttp 可用性自检：仅依赖项目核心依赖 httpx。"""
from __future__ import annotations


def availability() -> tuple[bool, str]:
    try:
        import httpx  # noqa: F401
        return True, "ok"
    except ImportError as e:
        return False, f"缺少依赖 {e.name}"

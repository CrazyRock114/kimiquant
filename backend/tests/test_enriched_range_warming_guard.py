"""get_enriched_range 的预热守卫与内存模式契约测试。

- enriched_history_memory_cache=True（常驻历史缓存模式）：
  预热期间不并发重算；冷缓存且未预热时同步重建。
- enriched_history_memory_cache=False（默认低内存常驻模式）：
  始终不常驻/不重建全量历史缓存，未命中直接返回 None 由调用方走磁盘计算路径。
"""
from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from app.config import settings
from app.tickflow.repository import KlineRepository


def _bare_repo() -> KlineRepository:
    """跳过 __init__ (避免 DataStore/目录依赖), 只装配守卫涉及的属性。"""
    repo = KlineRepository.__new__(KlineRepository)
    repo._enriched_history_cache = None
    repo._enriched_warming = True
    return repo


@pytest.mark.parametrize("keep_hist", [True, False])
def test_get_enriched_range_returns_none_while_warming(monkeypatch, keep_hist):
    monkeypatch.setattr(settings, "enriched_history_memory_cache", keep_hist)
    repo = _bare_repo()
    refresh_calls: list[int] = []

    def _spy_refresh():
        refresh_calls.append(1)

    repo._refresh_enriched = _spy_refresh  # type: ignore[method-assign]

    result = repo.get_enriched_range(date(2026, 1, 1), date(2026, 8, 14))

    assert result is None
    assert refresh_calls == [], "预热期间不得触发 _refresh_enriched"


def test_get_enriched_range_rebuilds_when_cold_and_not_warming(monkeypatch):
    monkeypatch.setattr(settings, "enriched_history_memory_cache", True)
    repo = _bare_repo()
    repo._enriched_warming = False
    built = pl.DataFrame({
        "symbol": ["600000.SH", "600000.SH"],
        "date": [date(2026, 1, 1), date(2026, 8, 14)],
    })

    def _fake_refresh():
        repo._enriched_history_cache = built

    repo._refresh_enriched = _fake_refresh  # type: ignore[method-assign]

    result = repo.get_enriched_range(date(2026, 1, 1), date(2026, 8, 14))

    assert result is not None
    assert result.height == 2
    assert result["symbol"].unique().to_list() == ["600000.SH"]


def test_get_enriched_range_low_memory_returns_none_without_cold_rebuild(monkeypatch):
    monkeypatch.setattr(settings, "enriched_history_memory_cache", False)
    repo = _bare_repo()
    repo._enriched_warming = False
    refresh_calls: list[int] = []

    def _spy_refresh():
        refresh_calls.append(1)

    repo._refresh_enriched = _spy_refresh  # type: ignore[method-assign]
    result = repo.get_enriched_range(date(2026, 1, 1), date(2026, 8, 14))
    assert result is None
    assert refresh_calls == [], "低内存模式不得为单请求触发全量历史重算"

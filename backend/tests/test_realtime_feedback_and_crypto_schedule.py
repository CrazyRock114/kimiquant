"""阶段2B：实时开关失败可见反馈 + Crypto 定时同步与独立缓存刷新测试。"""
from __future__ import annotations

from types import SimpleNamespace

import polars as pl
import pytest

from app.api import settings as settings_api
from app.jobs import daily_pipeline
from app.services import data_integrity, preferences
from app.services.quote_service import QuoteService


def _fake_request(qs):
    return SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(quote_service=qs, depth_service=None, repo=None)))


def _base_toggle_mocks(monkeypatch):
    store: dict = {}
    saved_history: list[dict] = []

    def _save(d):
        store.update(d)
        saved_history.append(dict(d))

    monkeypatch.setattr(preferences, "load", lambda: dict(store))
    monkeypatch.setattr(preferences, "save", _save)
    monkeypatch.setattr(preferences, "get_realtime_data_provider", lambda: "cnhttp")
    monkeypatch.setattr(preferences, "get_realtime_quotes_enabled", lambda: bool(store.get("realtime_quotes_enabled", False)))
    monkeypatch.setattr(preferences, "get_realtime_watchlist_symbols", lambda: ["600000.SH"])
    monkeypatch.setattr(data_integrity, "scan_recent_integrity", lambda *a, **k: [])
    return store, saved_history


def test_realtime_toggle_probe_failure_rolls_back_with_error(monkeypatch):
    _base_toggle_mocks(monkeypatch)
    enabled = {"flag": False}
    qs = SimpleNamespace(
        is_realtime_allowed=lambda: True,
        is_paused=lambda: False,
        realtime_mode=lambda: "full_market",
        probe_realtime=lambda: (False, "腾讯实时行情探测失败: connection refused"),
        enable=lambda: enabled.__setitem__("flag", True),
        disable=lambda: enabled.__setitem__("flag", False),
    )
    req = settings_api.RealtimeQuotesPrefs(realtime_quotes_enabled=True)
    res = settings_api.update_realtime_quotes(req, _fake_request(qs))
    assert res["realtime_quotes_enabled"] is False
    assert "connection refused" in res["error"]
    assert enabled["flag"] is False


def test_realtime_toggle_probe_success_enables(monkeypatch):
    _base_toggle_mocks(monkeypatch)
    enabled = {"flag": False}
    qs = SimpleNamespace(
        is_realtime_allowed=lambda: True,
        is_paused=lambda: False,
        realtime_mode=lambda: "full_market",
        probe_realtime=lambda: (True, None),
        enable=lambda: enabled.__setitem__("flag", True),
        disable=lambda: enabled.__setitem__("flag", False),
    )
    req = settings_api.RealtimeQuotesPrefs(realtime_quotes_enabled=True)
    res = settings_api.update_realtime_quotes(req, _fake_request(qs))
    assert res["realtime_quotes_enabled"] is True
    assert enabled["flag"] is True


def test_quote_service_status_exposes_fetch_error_state(monkeypatch):
    monkeypatch.setattr(preferences, "load", lambda: {})
    qs = QuoteService()
    qs._record_fetch_error("pytdx 返回空")
    qs._record_fetch_error("pytdx 返回空")
    st = qs.status()
    assert st["last_error"] == "pytdx 返回空"
    assert st["consecutive_failures"] == 2
    assert st["last_error_at"] is not None
    qs._record_fetch_ok()
    st2 = qs.status()
    assert st2["last_error"] is None and st2["consecutive_failures"] == 0


def test_scheduler_registers_utc_crypto_daily_sync(monkeypatch, tmp_path):
    from app.tickflow.repository import DataStore, KlineRepository

    registered = []

    class _FakeScheduler:
        def __init__(self, timezone=None):
            self.timezone = timezone

        def add_job(self, func, trigger=None, id=None, **kw):
            registered.append((id, trigger, kw))

        def start(self):
            pass

        def shutdown(self, wait=False):
            pass

    monkeypatch.setattr(daily_pipeline, "AsyncIOScheduler", _FakeScheduler)
    repo = KlineRepository(DataStore(tmp_path))
    daily_pipeline.set_app_state(SimpleNamespace(capabilities=None, quote_service=None, depth_service=None))
    capset = SimpleNamespace(has=lambda c: False)
    daily_pipeline.start_scheduler(repo, capset)

    ids = [r[0] for r in registered]
    assert "crypto_daily_sync" in ids
    _, trig, _ = next(r for r in registered if r[0] == "crypto_daily_sync")
    fields = {f.name: str(f) for f in trig.fields}
    assert fields["hour"] == "0" and fields["minute"] == "20"
    tz = trig.timezone
    tz_key = getattr(tz, "key", str(tz))
    assert tz_key == "UTC"


def test_run_market_sync_crypto_empty_raises_and_never_clears_cn_cache(monkeypatch, tmp_path):
    from app.plugins.binance.provider import BinanceProvider
    from app.services import instrument_sync
    from app.tickflow.repository import DataStore, KlineRepository

    repo = KlineRepository(DataStore(tmp_path))
    monkeypatch.setattr(instrument_sync, "sync_crypto_instruments", lambda d: 2)
    monkeypatch.setattr(
        repo, "get_instruments_asset",
        lambda asset_type, market="cn": pl.DataFrame({"symbol": ["BTCUSDT.CRYPTO", "ETHUSDT.CRYPTO"]}),
    )
    monkeypatch.setattr(BinanceProvider, "get_daily", lambda self, *a, **k: pl.DataFrame())
    monkeypatch.setattr(repo, "clear_cache", lambda: (_ for _ in ()).throw(AssertionError("crypto 维表同步不应清空 A 股缓存")))
    monkeypatch.setattr(daily_pipeline, "_invalidate", lambda *a, **k: None)

    with pytest.raises(RuntimeError, match="crypto 日K拉取为空"):
        daily_pipeline.run_market_sync("crypto", repo)

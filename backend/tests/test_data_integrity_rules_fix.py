"""阶段1修复回归测试：A股宇宙隔离、过滤边界 NaN 保护、空表视图、管道假成功拦截、除权幂等。"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from types import SimpleNamespace

import numpy as np
import polars as pl
import pytest

from app.backtest.matrix import build_basic_filter_mask
from app.jobs import daily_pipeline
from app.jobs.daily_pipeline import PipelineStageError
from app.markets import cn_a_share_expr, is_cn_a_share_symbol
from app.services import kline_sync
from app.tickflow.repository import DataStore, KlineRepository


@pytest.mark.parametrize("symbol,expected", [
    ("600000.SH", True),
    ("688981.SH", True),
    ("000001.SZ", True),
    ("300750.SZ", True),
    ("920344.BJ", True),
    ("000001.SH", False),   # 上证指数
    ("510300.SH", False),   # ETF
    ("900901.SH", False),   # B股
    ("200001.SZ", False),   # B股
    ("BTCUSDT.CRYPTO", False),
    ("00700.HK", False),
    ("AAPL.US", False),
])
def test_is_cn_a_share_symbol(symbol, expected):
    assert is_cn_a_share_symbol(symbol) is expected
    df = pl.DataFrame({"symbol": [symbol]})
    assert bool(df.select(cn_a_share_expr())[0, 0]) is expected


def test_apply_bound_zero_shares_with_nan_gaps_not_wiped():
    """复现 400 只 pytdx 股票全灭根因：total_shares 全 0 但矩阵存在缺口 NaN。"""
    from app.backtest.matrix import MarketDataMatrix

    t = 5
    close = np.full((t, 3), 10.0)
    # 模拟三只股票各自在不同交易日无 bar（矩阵 NaN 缺口）
    close[1, 0] = np.nan
    close[2, 1] = np.nan
    close[3, 2] = np.nan
    total_shares = np.full((t, 3), np.nan)
    total_shares[:, :] = np.where(np.isfinite(close), 0.0, np.nan)
    fields = {"total_shares": total_shares, "close": close}
    m = MarketDataMatrix(
        timestamps=np.arange(t),
        timestamp_labels=tuple(f"2026-01-0{i+1}" for i in range(t)),
        session_ids=np.zeros(t, dtype=int),
        symbols=("600001.SH", "600002.SH", "600003.SH"),
        names=("a", "b", "c"),
        open=close, high=close, low=close, close=close,
        volume=np.where(np.isfinite(close), 1000.0, np.nan),
        tradable=np.isfinite(close),
        limit_up_locked=np.zeros((t, 3), dtype=np.uint8),
        limit_down_locked=np.zeros((t, 3), dtype=np.uint8),
        fields=fields,
    )
    mask = build_basic_filter_mask(m, {"enabled": True, "market_cap_min": 1_000_000_000})
    assert mask.sum() > 0  # 字段全局缺失应跳过市值过滤，而非整池清零


def test_market_cap_bound_applies_with_real_shares_and_nan_gaps():
    from app.backtest.matrix import MarketDataMatrix

    t = 4
    close = np.full((t, 2), 10.0)
    close[0, 1] = np.nan
    shares = np.full((t, 2), 2e8)  # 每只 2 亿股 → 市值 20 亿
    fields = {"total_shares": shares}
    m = MarketDataMatrix(
        timestamps=np.arange(t),
        timestamp_labels=tuple(f"2026-01-0{i+1}" for i in range(t)),
        session_ids=np.zeros(t, dtype=int),
        symbols=("600001.SH", "600002.SH"),
        names=("a", "b"),
        open=close, high=close, low=close, close=close,
        volume=np.full((t, 2), 1000.0),
        tradable=np.isfinite(close),
        limit_up_locked=np.zeros((t, 2), dtype=np.uint8),
        limit_down_locked=np.zeros((t, 2), dtype=np.uint8),
        fields=fields,
    )
    ok_mask = build_basic_filter_mask(m, {"enabled": True, "market_cap_min": 1e9})
    assert ok_mask[1:, 0].all() and ok_mask[1:, 1].all()
    strict_mask = build_basic_filter_mask(m, {"enabled": True, "market_cap_min": 5e9})
    assert not strict_mask.any()


def test_get_instruments_asset_cn_excludes_crypto_and_indices(tmp_path):
    repo = KlineRepository(DataStore(tmp_path))
    inst = pl.DataFrame({
        "symbol": ["600000.SH", "000001.SZ", "000001.SH", "510300.SH", "BTCUSDT.CRYPTO"],
        "name": ["浦发银行", "平安银行", "上证指数", "沪深300ETF", "BTC"],
        "market": ["cn", "cn", "cn", "cn", "crypto"],
    })
    repo._instruments_cache = inst
    cn = repo.get_instruments_asset("stock", "cn")
    assert set(cn["symbol"].to_list()) == {"600000.SH", "000001.SZ"}
    cr = repo.get_instruments_asset("stock", "crypto")
    assert set(cr["symbol"].to_list()) == {"BTCUSDT.CRYPTO"}


def test_empty_duckdb_views_queryable_and_rebuild_includes_all(tmp_path):
    repo = KlineRepository(DataStore(tmp_path))
    for view in ("kline_daily", "kline_etf_daily", "kline_minute", "adj_factor_etf", "instruments_etf", "kline_daily_crypto"):
        assert repo.db.execute(f"SELECT count(*) FROM {view}").fetchone()[0] == 0
    repo.rebuild_views()
    for view in ("kline_etf_minute", "kline_daily_us", "kline_enriched_crypto"):
        assert repo.db.execute(f"SELECT count(*) FROM {view}").fetchone()[0] == 0
    d0 = date(2026, 12, 21)
    df = pl.DataFrame({
        "symbol": ["600000.SH"], "date": [d0],
        "open": [10.0], "high": [10.5], "low": [9.9], "close": [10.2],
        "volume": [1000.0], "amount": [1020000.0],
    })
    repo.append_daily(df)
    repo.rebuild_views()
    assert repo.db.execute("SELECT count(*) FROM kline_daily").fetchone()[0] == 1


def test_resolve_universe_custom_daily_never_calls_tickflow_pool_and_excludes_crypto(tmp_path, monkeypatch):
    repo = KlineRepository(DataStore(tmp_path))
    inst = pl.DataFrame({
        "symbol": ["600000.SH", "BTCUSDT.CRYPTO"],
        "name": ["浦发银行", "BTC"],
        "market": ["cn", "crypto"],
    })
    (tmp_path / "instruments").mkdir(exist_ok=True)
    inst.write_parquet(tmp_path / "instruments" / "instruments.parquet")
    monkeypatch.setattr(daily_pipeline.settings, "data_dir", tmp_path)
    monkeypatch.setattr("app.services.preferences.get_daily_data_provider", lambda: "cnhttp")
    monkeypatch.setattr(daily_pipeline, "DEMO_SYMBOLS", ["000001.SZ"])

    def _pool(name, refresh=False):
        assert name != "CN_Equity_A", "custom daily provider must not call TickFlow CN_Equity_A pool"
        return ["600000.SH", "ETHUSDT.CRYPTO"] if name == "watchlist" else []

    monkeypatch.setattr(daily_pipeline, "get_pool", _pool)
    capset = SimpleNamespace(has=lambda cap: True)
    u = daily_pipeline._resolve_universe(capset, repo)
    assert "600000.SH" in u and "000001.SZ" in u
    assert all(not s.endswith(".CRYPTO") for s in u)


def test_adj_factor_custom_sync_idempotent_and_change_aware(tmp_path, monkeypatch):
    repo = KlineRepository(DataStore(tmp_path))
    state = {"df": pl.DataFrame({
        "symbol": ["600000.SH", "600000.SH"],
        "trade_date": [date(2026, 7, 16), date(2025, 7, 16)],
        "ex_factor": [1.047, 1.05],
    })}

    class _AdjProvider:
        def get_adj_factors(self, symbols, start_time, end_time, asset_type="stock", on_chunk_done=None):
            return state["df"]

    monkeypatch.setattr(kline_sync.preferences, "get_adj_factor_provider", lambda: "fakeadj")
    monkeypatch.setattr(kline_sync.preferences, "get_daily_data_provider", lambda: "fakeadj")
    from app.data_providers import custom as custom_sources
    monkeypatch.setattr(custom_sources, "provider_has_dataset", lambda n, d: True)
    monkeypatch.setattr(custom_sources, "get_provider", lambda n: _AdjProvider())

    added1, aff1 = kline_sync.sync_adj_factor(["600000.SH"], repo, None, asset_type="stock")
    assert added1 == 2 and aff1 == ["600000.SH"]

    added2, aff2 = kline_sync.sync_adj_factor(["600000.SH"], repo, None, asset_type="stock")
    assert (added2, aff2) == (0, [])  # 重叠窗口重复拉取幂等

    df3 = state["df"].clone()
    df3[0, "ex_factor"] = 1.048
    state["df"] = df3
    _, aff3 = kline_sync.sync_adj_factor(["600000.SH"], repo, None, asset_type="stock")
    assert aff3 == ["600000.SH"]


def test_run_now_zero_daily_write_raises_pipeline_stage_error(tmp_path, monkeypatch):
    from app.services import data_integrity, instrument_sync

    repo = KlineRepository(DataStore(tmp_path))
    prev = date(2026, 12, 18)
    df = pl.DataFrame({
        "symbol": [f"6000{i:02d}.SH" for i in range(150)],
        "date": [prev] * 150,
        "open": [10.0] * 150, "high": [10.2] * 150, "low": [9.9] * 150, "close": [10.1] * 150,
        "volume": [1000.0] * 150, "amount": [10100.0] * 150,
    })
    repo.append_daily(df)
    repo.rebuild_views()

    monkeypatch.setattr(instrument_sync, "sync_instruments", lambda data_dir: 0)
    monkeypatch.setattr(data_integrity, "scan_recent_integrity", lambda *a, **k: [])
    monkeypatch.setattr(daily_pipeline.kline_sync, "sync_and_persist_daily_batch", lambda *a, **k: 0)
    monkeypatch.setattr("app.services.preferences.get_daily_data_provider", lambda: "cnhttp")
    monkeypatch.setattr("app.services.preferences.get_adj_factor_provider", lambda: "same_as_daily")
    monkeypatch.setattr(daily_pipeline, "_invalidate", lambda *a, **k: None)

    capset = SimpleNamespace(has=lambda cap: False)
    with pytest.raises(PipelineStageError) as exc:
        daily_pipeline.run_now(repo, capset, override_start_date=prev)
    assert any("0 行" in e for e in exc.value.errors)


def test_pytdx_minute_early_break_on_old_page():
    from app.plugins.pytdx import provider as tdx_mod

    class _MinuteAPI:
        def __init__(self):
            self.calls = 0

        def get_security_bars(self, cat, m, c, start, count):
            self.calls += 1
            return [
                {"year": 2020, "month": 1, "day": 1, "hour": 10, "minute": i % 60,
                 "open": 10.0, "high": 10.1, "low": 9.9, "close": 10.0, "vol": 1, "amount": 10}
                for i in range(800)
            ]

        def disconnect(self):
            pass

    p = tdx_mod.PytdxProvider(hosts=["fakehost"])
    api = _MinuteAPI()
    p._api = api
    try:
        df = p.get_minute(["600000.SH"], datetime(2026, 9, 22, 9, 30), datetime(2026, 9, 22, 15, 0))
        assert df.is_empty()
        assert api.calls == 1  # 一页 800 根全早于 start_time 即停止，不再翻完全部历史
    finally:
        p.close()


def test_pytdx_adj_factor_paginates_past_800_bars_for_pre_close():
    from datetime import date as _d

    from app.plugins.pytdx import provider as tdx_mod

    # 第 0 页 800 根：2024-06 ~ 2025-09；第 1 页 800 根：更早历史，包含除权日前收盘
    recent = []
    for k in range(800):
        dd = _d(2026, 12, 31) - timedelta(days=k)
        recent.append({"year": dd.year, "month": dd.month, "day": dd.day, "hour": 15, "minute": 0,
                       "open": 9.0, "high": 10.0, "low": 9.0, "close": 9.0, "vol": 10, "amount": 90})
    recent.reverse()
    older = []
    for k in range(800):
        dd = _d(2024, 6, 19) - timedelta(days=k)
        older.append({"year": dd.year, "month": dd.month, "day": dd.day, "hour": 15, "minute": 0,
                      "open": 20.0, "high": 21.0, "low": 19.0, "close": 20.0,
                      "vol": 10, "amount": 200})

    class _AdjAPI:
        def get_xdxr_info(self, m, c):
            return [{"year": 2024, "month": 6, "day": 20, "category": 1,
                     "fenhong": 2.0, "peigujia": 0.0, "songzhuangu": 0.0, "peigu": 0.0}]

        def get_security_bars(self, cat, m, c, start, count):
            return (recent if start == 0 else older)[0:count]

        def disconnect(self):
            pass

    p = tdx_mod.PytdxProvider(hosts=["fakehost"])
    p._api = _AdjAPI()
    try:
        df = p.get_adj_factors(["600000.SH"], datetime(2024, 6, 1), datetime(2024, 6, 30))
        assert df.height == 1
        # pre = 2024-06-19 收盘 20.0, post = 20 - 0.2 = 19.8
        assert abs(df["ex_factor"][0] - (20.0 / 19.8)) < 1e-9
    finally:
        p.close()


def test_kline_sync_custom_partial_failure_above_5pct_raises(monkeypatch, tmp_path):
    from types import SimpleNamespace

    repo = KlineRepository(DataStore(tmp_path))

    class _P:
        def __init__(self):
            self.last_failed_symbols = [f"600{i:03d}.SH" for i in range(20)]  # 20/200 = 10%

        def get_daily(self, *a, **k):
            return pl.DataFrame()

    monkeypatch.setattr(kline_sync.preferences, "get_daily_data_provider", lambda: "fake")
    from app.data_providers import custom as custom_sources
    monkeypatch.setattr(custom_sources, "provider_has_dataset", lambda n, d: True)
    monkeypatch.setattr(custom_sources, "get_provider", lambda n: _P())

    with pytest.raises(RuntimeError, match="超 5%"):
        kline_sync.sync_and_persist_daily_batch(
            [f"600{i:03d}.SH" for i in range(200)], repo, SimpleNamespace(), start_date=None, end_date=None
        )


def test_low_memory_mode_skips_resident_history_cache(tmp_path, monkeypatch):
    from app.config import settings

    monkeypatch.setattr(settings, "enriched_history_memory_cache", False)
    repo = KlineRepository(DataStore(tmp_path))
    d0, d1 = date(2026, 12, 19), date(2026, 12, 21)
    for d in (d0, d1):
        n = 120
        df_e = pl.DataFrame({
            "symbol": [f"600{i:03d}.SH" for i in range(n)],
            "date": [d] * n,
            "open": [10.0] * n, "high": [10.5] * n, "low": [9.8] * n, "close": [10.2] * n,
            "volume": [1000.0] * n, "amount": [10200.0] * n,
            "raw_close": [10.2] * n, "raw_high": [10.5] * n, "raw_low": [9.8] * n,
            "turnover_rate": [1.2] * n,
            "consecutive_limit_ups": pl.Series([0] * n, dtype=pl.UInt32), "consecutive_limit_downs": pl.Series([0] * n, dtype=pl.UInt32),
        })
        repo.append_enriched(df_e)
    repo.rebuild_views()
    repo._instruments_cache = pl.DataFrame({"symbol": ["600000.SH"], "name": ["test"], "float_shares": [1e8]})
    repo._enriched_cache = None
    repo._live_agg_cache = None
    repo._enriched_history_cache = None

    repo._refresh_enriched()
    assert repo._enriched_history_cache is None  # 不常驻百万行历史缓存
    latest_df, latest_dt = repo.get_enriched_latest()
    assert latest_dt == d1 and latest_df.height > 0  # 最新截面仍在内存可用
    assert repo.get_enriched_range(d0, d1) is None  # 区间查询返回未命中让调用方走磁盘回退
    la = repo.get_live_agg()
    assert not la.is_empty()  # live_agg 通过 parquet 降级正常构建


def test_isolated_warmup_matches_inline_results(tmp_path, monkeypatch):
    from app.config import settings

    monkeypatch.setattr(settings, "enriched_history_memory_cache", False)
    store = DataStore(tmp_path)
    (tmp_path / "instruments").mkdir(exist_ok=True)
    pl.DataFrame({
        "symbol": ["600000.SH", "000001.SZ"],
        "name": ["浦发银行", "平安银行"],
        "float_shares": [3e10, 2e10],
        "limit_up": [11.0, 13.0],
        "limit_down": [9.0, 10.0],
    }).write_parquet(tmp_path / "instruments" / "instruments.parquet")

    for d in (date(2026, 12, 18), date(2026, 12, 21)):
        df_e = pl.DataFrame({
            "symbol": ["600000.SH", "000001.SZ"],
            "date": [d, d],
            "open": [10.0, 11.0], "high": [10.5, 11.5], "low": [9.8, 10.5], "close": [10.2, 11.2],
            "volume": [1000.0, 2000.0], "amount": [10200.0, 22400.0],
            "raw_close": [10.2, 11.2], "raw_high": [10.5, 11.5], "raw_low": [9.8, 10.5],
            "turnover_rate": [1.2, 1.0],
            "consecutive_limit_ups": pl.Series([0, 0], dtype=pl.UInt32),
            "consecutive_limit_downs": pl.Series([0, 0], dtype=pl.UInt32),
        })
        store_enr_dir = tmp_path / "kline_daily_enriched" / f"date={d.isoformat()}"
        store_enr_dir.mkdir(parents=True, exist_ok=True)
        df_e.write_parquet(store_enr_dir / "part.parquet")
        # 也写 kline_daily 供 _restore_missing_latest_rows 检查
        daily_dir = tmp_path / "kline_daily" / f"date={d.isoformat()}"
        daily_dir.mkdir(parents=True, exist_ok=True)
        df_e.drop("turnover_rate", "consecutive_limit_ups", "consecutive_limit_downs").write_parquet(daily_dir / "part.parquet")

    store._register_views()
    repo_inline = KlineRepository(store)
    repo_inline.refresh_cache()  # 载入 instruments 等
    repo_inline._refresh_enriched_inline()

    repo_iso = KlineRepository(store)
    repo_iso.refresh_cache()
    repo_iso._refresh_enriched()  # 走独立 spawn 子进程路径

    a = repo_inline.get_enriched_latest()[0].sort("symbol")
    b = repo_iso.get_enriched_latest()[0].sort("symbol")
    assert b.height == 2
    assert a.select(b.columns).equals(b), "子进程与进程内最新截面结果不一致"
    la_a = repo_inline.get_live_agg().sort("symbol")
    la_b = repo_iso.get_live_agg().sort("symbol")
    assert la_a.equals(la_b), "子进程与进程内 live_agg 结果不一致"
    assert repo_iso._enriched_history_cache is None


def test_rps_low_memory_fallback_produces_rows(tmp_path, monkeypatch):
    from app.services import rps_rotation

    syms = ["600000.SH", "000001.SZ"]
    trading_days: list[date] = []
    cur = date(2026, 12, 1)
    while len(trading_days) < 15:
        if cur.weekday() < 5:
            trading_days.append(cur)
        cur += timedelta(days=1)
    enr_dir = tmp_path / "kline_daily_enriched"
    for i, d in enumerate(trading_days):
        c1 = round(10.0 * (1.01 ** i), 4)
        c2 = round(20.0 * (1.0 - 0.005 * i), 4)
        df = pl.DataFrame({
            "symbol": syms, "date": [d, d],
            "open": [c1, c2], "high": [c1 + 0.1, c2 + 0.1], "low": [c1 - 0.1, c2 - 0.1],
            "close": [c1, c2], "volume": [1000.0, 2000.0], "amount": [1e5, 2e5],
            "raw_close": [c1, c2], "raw_high": [c1, c2], "raw_low": [c1, c2],
            "turnover_rate": [1.0, 1.0],
            "consecutive_limit_ups": pl.Series([0, 0], dtype=pl.UInt32),
            "consecutive_limit_downs": pl.Series([0, 0], dtype=pl.UInt32),
        })
        p = enr_dir / f"date={d.isoformat()}"
        p.mkdir(parents=True, exist_ok=True)
        df.write_parquet(p / "part.parquet")

    class _RepoShim:
        _enriched_history_cache = None
        def __init__(self):
            self.store = SimpleNamespace(data_dir=tmp_path)
        def get_enriched_range(self, *a, **k):
            return None
        def latest_enriched_date(self, asset_type="stock"):
            return trading_days[-1]

    monkeypatch.setattr(rps_rotation, "_load_concept_map_df", lambda repo, kind="concept": (
        pl.DataFrame({"_sym_up": syms, "concept": ["银行", "券商"]}), 2
    ))
    rps_rotation.invalidate_cache()
    try:
        res = rps_rotation.build_rps_rotation(_RepoShim(), days=7, kind="concept")
        assert res["concept_count"] == 2
        assert len(res["dates"]) >= 7
        latest_col = dict(res["columns"][res["dates"][0]])
        assert set(latest_col.keys()) == {"银行", "券商"}
        assert latest_col["银行"] > 0 and latest_col["券商"] < 0
        assert abs(latest_col["银行"] - 0.01) < 1e-5  # 精确等于每日 +1% 涨幅
    finally:
        rps_rotation.invalidate_cache()


def test_warmup_worker_produces_limit_and_turnover_columns(tmp_path, monkeypatch):
    from app.config import settings
    from app.tickflow.repository import _enriched_warmup_worker

    monkeypatch.setattr(settings, "enriched_history_memory_cache", False)
    (tmp_path / "instruments").mkdir(exist_ok=True)
    pl.DataFrame({
        "symbol": ["600000.SH", "000001.SZ"],
        "name": ["浦发银行", "平安银行"],
        "market": ["cn", "cn"],
        "float_shares": [3e10, 2e10],
        "total_shares": [3e10, 2e10],
        "limit_up": [11.2, 12.32],
        "limit_down": [9.18, 10.08],
    }).write_parquet(tmp_path / "instruments" / "instruments.parquet")

    d = date(2026, 12, 22)
    df_e = pl.DataFrame({
        "symbol": ["600000.SH", "000001.SZ"], "date": [d, d],
        "open": [10.0, 11.0], "high": [10.5, 11.5], "low": [9.8, 10.5], "close": [10.2, 11.2],
        "volume": [100000.0, 200000.0], "amount": [1020000.0, 2240000.0],
        "raw_close": [10.2, 11.2], "raw_high": [10.5, 11.5], "raw_low": [9.8, 10.5],
        "turnover_rate": [0.03, 0.10],
        "consecutive_limit_ups": pl.Series([0, 0], dtype=pl.UInt32),
        "consecutive_limit_downs": pl.Series([0, 0], dtype=pl.UInt32),
    })
    enr_p = tmp_path / "kline_daily_enriched" / f"date={d.isoformat()}"
    enr_p.mkdir(parents=True)
    df_e.write_parquet(enr_p / "part.parquet")
    daily_p = tmp_path / "kline_daily" / f"date={d.isoformat()}"
    daily_p.mkdir(parents=True)
    df_e.select(["symbol", "date", "open", "high", "low", "close", "volume", "amount"]).write_parquet(daily_p / "part.parquet")

    out_dir = tmp_path / "worker_out"
    out_dir.mkdir()
    _enriched_warmup_worker(str(tmp_path), str(out_dir))
    got = pl.read_ipc(out_dir / "today.ipc")
    for col in ("turnover_rate", "consecutive_limit_ups", "signal_limit_up"):
        assert col in got.columns, f"子进程预热结果缺少 {col}（instruments 未加载导致静默跳过）"
    assert got.filter(pl.col("turnover_rate") > 0).height == 2


def test_data_status_instruments_count_excludes_crypto(tmp_path):
    from app.api.data import _count_instruments_symbols, _safe_aggregate_instruments

    store = DataStore(tmp_path)
    repo = KlineRepository(store)
    pl.DataFrame({
        "symbol": ["600000.SH", "000001.SZ", "BTCUSDT.CRYPTO"],
        "name": ["浦发银行", "平安银行", "BTC"],
        "code": ["600000", "000001", "BTC"],
        "exchange": ["SH", "SZ", "BINANCE"],
        "market": ["cn", "cn", "crypto"],
        "as_of": [date(2026, 12, 22)] * 3,
    }).write_parquet(tmp_path / "instruments" / "instruments.parquet")
    store._register_views()
    assert _count_instruments_symbols(repo) == 2
    agg = _safe_aggregate_instruments(repo)
    assert agg is not None and agg["symbols_covered"] == 2 and agg["rows"] == 2

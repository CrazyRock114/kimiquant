"""cnhttp 插件契约测试（全离线 mock HTTP，固定字段顺序与单位口径）。"""
from __future__ import annotations

import math
from datetime import date, datetime

import polars as pl
import pytest

from app.market_time import CN_TZ
from app.plugins.cnhttp.provider import CnHttpProvider, _to_tx_code


def _tx_quote_line(
    tcode: str, *, name="浦发银行", price="10.60", prev="10.50", open_p="10.58",
    vol="391301", high="10.61", low="10.41", ts="20261222142610",
    amount_yuan="412022796", tr_pct="0.12", up="11.55", down="9.45",
    fshares="33305838300", tshares="33305838300",
) -> str:
    parts = [""] * 88
    parts[0] = "1"
    parts[1] = name
    parts[2] = tcode[2:]
    parts[3] = price
    parts[4] = prev
    parts[5] = open_p
    parts[6] = vol
    parts[30] = ts
    parts[31] = "0.10"
    parts[32] = "0.95"
    parts[33] = high
    parts[34] = low
    parts[35] = f"{price}/{vol}/{amount_yuan}"
    parts[37] = "41202"
    parts[38] = tr_pct
    parts[47] = up
    parts[48] = down
    parts[61] = "GP-A"
    parts[72] = fshares
    parts[73] = tshares
    return f'v_{tcode}="{"~".join(parts)}";'


@pytest.fixture()
def provider():
    p = CnHttpProvider(max_workers=2, min_instruments=1)
    yield p
    p.close()


def test_plugin_registered_and_selectable():
    from app.data_providers import custom as custom_sources
    from app.services import preferences

    assert custom_sources.is_builtin("cnhttp")
    assert custom_sources.provider_has_dataset("cnhttp", "daily")
    assert custom_sources.provider_has_dataset("cnhttp", "realtime")
    assert custom_sources.provider_has_dataset("cnhttp", "adj_factor")
    assert not custom_sources.provider_has_dataset("cnhttp", "minute")
    assert "cnhttp" in custom_sources.selectable_names()
    assert "cnhttp" in preferences._allowed_data_providers()
    assert "binance" not in preferences._allowed_data_providers()


def test_symbol_mapping(provider):
    assert _to_tx_code("600000.SH") == "sh600000"
    assert _to_tx_code("000001.SZ") == "sz000001"
    assert _to_tx_code("920344.BJ") == "bj920344"
    with pytest.raises(ValueError):
        _to_tx_code("BTCUSDT.CRYPTO")
    with pytest.raises(ValueError):
        _to_tx_code("00700.HK")


def test_get_daily_field_order_units_and_unfinished_bar(provider, monkeypatch):
    fixed_now = datetime(2026, 12, 22, 14, 0, tzinfo=CN_TZ)
    monkeypatch.setattr("app.plugins.cnhttp.provider.cn_now", lambda: fixed_now)
    monkeypatch.setattr("app.plugins.cnhttp.provider.cn_today", lambda: date(2026, 12, 22))

    payload = {
        "data": {
            "sh600000": {
                "day": [
                    # 注意腾讯顺序 [date, open, close, high, low, volume, info, tr, amount_wan]
                    ["2026-12-18", "10.50", "10.41", "10.57", "10.36", "494765.00", {}, "0.14", "51686.79"],
                    ["2026-12-21", "10.38", "10.50", "10.60", "10.38", "464184.00", {}, "0.14", "48793.78"],
                    ["2026-12-22", "10.58", "10.60", "10.61", "10.41", "391301.00", {}, "0.12", "41202.00"],
                ]
            }
        }
    }
    monkeypatch.setattr(provider, "_get_json", lambda *a, **k: payload)

    df = provider.get_daily(
        ["600000.SH"],
        datetime(2026, 12, 18), datetime(2026, 12, 22), asset_type="stock",
    )
    assert df.height == 2  # 14:00 未收盘，12-22 未完成日K必须剔除
    r = df.filter(pl.col("date") == date(2026, 12, 21)).to_dicts()[0]
    assert (r["open"], r["close"], r["high"], r["low"]) == (10.38, 10.50, 10.60, 10.38)
    assert r["volume"] == 464184.0
    assert math.isclose(r["amount"], 48793.78 * 10000.0, rel_tol=1e-12)

    # 15:30 收盘后包含当日已完结 bar
    monkeypatch.setattr("app.plugins.cnhttp.provider.cn_now", lambda: fixed_now.replace(hour=15, minute=30))
    df2 = provider.get_daily(
        ["600000.SH"], datetime(2026, 12, 18), datetime(2026, 12, 22), asset_type="stock",
    )
    assert df2.height == 3


def test_get_daily_rejects_ohlc_violations_and_fail_threshold(provider, monkeypatch):

    def _payload_bad(b):
        return {"data": {"sh600000": {"day": b}}}

    # high < close 异常 bar 剔除；仅剩合法 bar
    good = ["2026-12-21", "10.0", "10.2", "10.3", "9.9", "100.0", {}, "1.0", "1020.0"]
    bad = ["2026-12-22", "10.0", "10.5", "10.3", "9.9", "100.0", {}, "1.0", "1020.0"]
    monkeypatch.setattr(provider, "_get_json", lambda *a, **k: _payload_bad([good, bad]))
    monkeypatch.setattr("app.plugins.cnhttp.provider.cn_today", lambda: date(2026, 12, 22))
    monkeypatch.setattr("app.plugins.cnhttp.provider.cn_now", lambda: datetime(2026, 12, 23, 16, 0, tzinfo=CN_TZ))
    df = provider.get_daily(["600000.SH"], datetime(2026, 12, 1), datetime(2026, 12, 22))
    assert df.height == 1 and df["date"][0] == date(2026, 12, 21)

    # 30 标的全部网络失败（30 > max(20, 10%×30)=20）→ fail-closed 抛错
    def _boom(*a, **k):
        raise RuntimeError("network down")

    monkeypatch.setattr(provider, "_get_json", _boom)
    with pytest.raises(RuntimeError, match="超阈值"):
        provider.get_daily([f"6000{i:02d}.SH" for i in range(30)], datetime(2026, 12, 1), datetime(2026, 12, 20))

    # 30 标的只失败 2 只（≤阈值）→ 返回成功部分并记录 last_failed_symbols
    def _partial(t, url, params):
        if "sh600001," in params["param"] or "sh600002," in params["param"]:
            raise RuntimeError("boom")
        code = params["param"].split(",")[0]
        sfx = code[:2]
        sym = f"{code[2:]}.{sfx.upper()}"
        bar = ["2026-12-18", "10", "10.1", "10.2", "9.9", "100", {}, "1", "1000"]
        return {"data": {code: {"day": [bar]}}} if sym else {}

    monkeypatch.setattr(provider, "_get_json", _partial)
    df_ok = provider.get_daily([f"6000{i:02d}.SH" for i in range(30)], datetime(2026, 12, 1), datetime(2026, 12, 20))
    assert df_ok.height == 28
    assert set(provider.last_failed_symbols) == {"600001.SH", "600002.SH"}


def test_realtime_parsing_units_timestamp_and_suspended(provider, monkeypatch):
    text = (
        _tx_quote_line("sh600000")
        + _tx_quote_line("bj920344", name="三元基因", price="17.06", prev="17.62", vol="13305", ts="20261222142608", tr_pct="1.17")
        + _tx_quote_line("sz000002", price="0", prev="6.00")  # 停牌 0 价必须剔除
        + _tx_quote_line("sh000001", name="上证指数", price="3605.26", prev="3600.00")
    )
    monkeypatch.setattr(provider, "_get_text", lambda *a, **k: text)
    monkeypatch.setattr(provider, "_universe_symbols", ["600000.SH", "920344.BJ", "000002.SZ"])
    monkeypatch.setattr("app.plugins.cnhttp.provider.time.monotonic", lambda: 100.0)
    provider._universe_at = 100.0
    monkeypatch.setattr("app.services.preferences.get_realtime_index_symbols", lambda: ["000001.SH"])

    recs = provider.get_realtime()
    by_sym = {r["symbol"]: r for r in recs}
    assert set(by_sym.keys()) == {"600000.SH", "920344.BJ", "000001.SH"}
    r = by_sym["600000.SH"]
    assert r["volume"] == 391301.0
    assert r["amount"] == 412022796.0
    assert math.isclose(r["change_pct"], 0.10 / 10.50, rel_tol=1e-12)
    assert math.isclose(r["turnover_rate"], 0.12 / 100.0, rel_tol=1e-12)
    expected_ts = int(datetime(2026, 12, 22, 14, 26, 10, tzinfo=CN_TZ).timestamp() * 1000)
    assert r["timestamp"] == expected_ts

    # 跨模块契约：quote_service._build_quote_extra 把入口小数制 turnover_rate 转成百分数
    from app.services.quote_service import QuoteService
    extra = QuoteService._build_quote_extra([r])
    assert math.isclose(extra["turnover_rate"][0], 0.12, rel_tol=1e-9)

    # 全市场解析为 0 时抛异常，不返回空列表假成功
    monkeypatch.setattr(provider, "_get_text", lambda *a, **k: 'v_sh600000="";')
    monkeypatch.setattr("app.services.preferences.get_realtime_index_symbols", list)
    with pytest.raises(RuntimeError):
        provider.get_realtime()


def test_get_instruments_shares_and_limits(provider, monkeypatch):
    text = (
        _tx_quote_line("sh600000")
        + _tx_quote_line("sh510300")  # ETF 不属于 A 股股票号段，应被排除
        + _tx_quote_line("sz000999", price="0")  # 退市无报价剔除
        + _tx_quote_line("sz000003", price="8.5", prev="8.5", up="-1", down="-1", ts="20210101090000")  # 历史退市缓存价剔除
    )
    monkeypatch.setattr(provider, "_candidate_symbols_from_local", lambda: ["600000.SH"])
    monkeypatch.setattr(provider, "_bootstrap_candidates", staticmethod(lambda: ["600000.SH", "510300.SH"]))
    monkeypatch.setattr(provider, "_get_text", lambda *a, **k: text)

    rows = provider.get_instruments("stock")
    assert [r["symbol"] for r in rows] == ["600000.SH"]
    ext = rows[0]["ext"]
    assert ext["total_shares"] == 33305838300.0
    assert ext["float_shares"] == 33305838300.0
    assert ext["limit_up"] == 11.55 and ext["limit_down"] == 9.45

    from app.services.instrument_sync import _flatten_instruments
    flat = _flatten_instruments(rows)
    assert flat[0]["market"] == "cn" and flat[0]["exchange"] == "SH"


def test_adj_factors_pre_close_and_formula(provider, monkeypatch):
    events = [
        {"symbol": "600000.SH", "date": date(2026, 7, 16), "cash10": 4.2, "bonus10": 0.0},
        {"symbol": "301503.SZ", "date": date(2026, 7, 28), "cash10": 3.5, "bonus10": 3.0},
        {"symbol": "600999.SH", "date": date(2026, 7, 20), "cash10": 1.0, "bonus10": 0.0},  # 不在 symbols 内
    ]
    monkeypatch.setattr(provider, "_fetch_bonus_events", lambda s, e: events)

    def _bars(sym, s, e, exclude_unfinished):
        rows = (
            [
                {"date": date(2026, 7, 14), "close": 9.16},
                {"date": date(2026, 7, 15), "close": 9.31},
                {"date": date(2026, 7, 16), "close": 8.85},
            ]
            if sym == "600000.SH"
            else [
                {"date": date(2026, 7, 27), "close": 10.0},
                {"date": date(2026, 7, 28), "close": 7.4},
            ]
        )
        return [{"symbol": sym, **r} for r in rows]

    monkeypatch.setattr(provider, "_fetch_daily_rows_one", _bars)
    df = provider.get_adj_factors(
        ["600000.SH", "301503.SZ"],
        datetime(2026, 7, 1), datetime(2026, 7, 31),
    ).sort("symbol")

    assert df.height == 2
    f1 = df.filter(pl.col("symbol") == "600000.SH")["ex_factor"][0]
    assert math.isclose(f1, 9.31 / (9.31 - 0.42), rel_tol=1e-12)
    f2 = df.filter(pl.col("symbol") == "301503.SZ")["ex_factor"][0]
    expected_post = (10.0 - 3.5 / 10) / (1 + 3.0 / 10)
    assert math.isclose(f2, 10.0 / expected_post, rel_tol=1e-12)

    # ETF 明确返回空不伪造
    assert provider.get_adj_factors(["510300.SH"], date(2026, 1, 1), date(2026, 12, 1), asset_type="etf").is_empty()


def test_index_daily_uses_custom_daily_when_configured(monkeypatch):

    from app.services import index_sync

    custom_df = pl.DataFrame({
        "symbol": ["000001.SH"], "date": [date(2026, 12, 21)],
        "open": [3600.0], "high": [3620.0], "low": [3590.0], "close": [3610.0],
        "volume": [1e6], "amount": [2e9],
    })
    monkeypatch.setattr(kline_sync := index_sync.kline_sync, "fetch_custom_daily", lambda *a, **k: custom_df)
    monkeypatch.setattr(kline_sync, "sync_daily_batch", lambda *a, **k: (_ for _ in ()).throw(AssertionError("不应调 TickFlow SDK")))
    monkeypatch.setattr(index_sync, "resolve_limit", lambda *a, **k: type("L", (), {"rpm": 0, "batch": 10})())
    monkeypatch.setattr(index_sync, "min_batch", lambda *a, **k: 10)
    monkeypatch.setattr(index_sync, "sleep_between_batches", lambda *a, **k: None)
    monkeypatch.setattr(index_sync, "compute_enriched", lambda raw, factors=None, instruments=None: raw)
    monkeypatch.setattr(index_sync.preferences, "get_index_daily_batch_size", lambda: 10)

    appended: list[pl.DataFrame] = []

    class _Repo:
        def get_index_instruments(self):
            return pl.DataFrame({"symbol": ["000001.SH"], "asset_type": ["index"]})

        def append_index_daily(self, df):
            appended.append(df)

        def append_index_enriched(self, df):
            pass

        def refresh_index_views(self):
            pass

    capset = type("C", (), {"has": lambda self, cap: True})()
    n = index_sync.sync_and_persist_index_daily(_Repo(), capset, start_date=datetime(2026, 12, 20), end_date=datetime(2026, 12, 21))
    assert n == 1 and appended[0].height == 1


def test_compute_adj_factors_from_bars_strict_pre_date():
    from app.plugins.cnhttp.provider import compute_adj_factors_from_bars

    events = [{"symbol": "600000.SH", "date": date(2026, 7, 16), "cash10": 4.2, "bonus10": 0.0}]
    bars = pl.DataFrame({
        "symbol": ["600000.SH", "600000.SH", "600000.SH"],
        "date": [date(2026, 7, 15), date(2026, 7, 16), date(2026, 7, 17)],
        "close": [9.31, 8.85, 8.90],
    })
    out = compute_adj_factors_from_bars(events, bars)
    assert out.height == 1
    assert out["trade_date"][0] == date(2026, 7, 16)
    assert math.isclose(out["ex_factor"][0], 9.31 / (9.31 - 0.42), rel_tol=1e-12)


def test_vol_to_lots_star_market_shares_vs_mainboard_lots():
    from app.plugins.cnhttp.provider import _vol_to_lots

    # 主板 600000 已是手：VWAP(手)=10.51 在 [10.38, 10.60] 内，保持不变
    assert _vol_to_lots(464184.0, 487937800.0, 10.38, 10.60, "600000.SH") == 464184.0
    # 科创板 688130 是股：若误当手 VWAP=0.039 远低于最低价 3.74 → 必须除以 100 归一为手
    v = _vol_to_lots(22546389.0, 87479789.0, 3.74, 4.95, "688130.SH")
    assert abs(v - 225463.89) < 1e-6
    # 归一后 VWAP 落在当日区间且换手率（volume手*10000/流通股）<100%（A股 T+1 数学上界）
    assert 3.74 <= 87479789.0 / (v * 100) <= 4.95
    assert v * 10000 / 60285094.0 < 100
    # 无成交额时按板块规则兜底
    assert _vol_to_lots(10000.0, None, 10.0, 11.0, "688130.SH") == 100.0
    assert _vol_to_lots(10000.0, None, 10.0, 11.0, "600000.SH") == 10000.0


def test_get_daily_and_realtime_normalize_star_volume(provider, monkeypatch):
    payload = {
        "data": {
            "sh688130": {
                "day": [["2026-12-22", "4.10", "4.28", "4.95", "3.74", "22546389.0", {}, "1.0", "8747.98"]]
            }
        }
    }
    monkeypatch.setattr("app.plugins.cnhttp.provider.cn_today", lambda: date(2026, 12, 23))
    monkeypatch.setattr("app.plugins.cnhttp.provider.cn_now", lambda: datetime(2026, 12, 23, 16, 0, tzinfo=CN_TZ))
    monkeypatch.setattr(provider, "_get_json", lambda *a, **k: payload)
    df = provider.get_daily(["688130.SH"], datetime(2026, 12, 22), datetime(2026, 12, 22))
    assert df.height == 1
    assert abs(df["volume"][0] - 225463.89) < 0.01

    # 实时快照同样归一手
    qline = _tx_quote_line("sh688130", price="4.28", prev="4.0", open_p="4.10", vol="22546389", high="4.95", low="3.74", amount_yuan="87479789")
    recs = provider._parse_quotes_text(qline)
    assert len(recs) == 1 and abs(recs[0]["volume"] - 225463.89) < 0.01

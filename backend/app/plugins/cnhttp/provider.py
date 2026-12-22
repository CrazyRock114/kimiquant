"""A 股免费 HTTP 数据源：腾讯日K/实时快照 + 东方财富分红送配除权因子。

数据契约（对齐 CONTRIBUTING.md §3）：
  - volume 统一为「手」（科创板 688/689 原始接口返回股，按 VWAP∈[low,high] 不变量自动归一 /100）；amount 单位「元」（b[8] 万元×10000）。
  - change_pct / amplitude / turnover_rate(实时入口) 为小数制（0.0366 = 3.66%）。
  - 日K close 等为不复权原始价；除权因子 ex_factor = pre / post（单次事件比值，非累积）。
  - 15:00（北京时间）收盘前 get_daily 不返回当日 bar，防止盘中半日快照污染日K历史。
  - 除权来源说明：东财 RPT_SHAREBONUS_DET（实施分配的派息/送股/转增），不含配股事件
    （近年 A 股配股极少；配股需求可切换 pytdx 除权源或后续扩展）。
"""
from __future__ import annotations

import contextlib
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from datetime import time as dt_time
from typing import ClassVar

import httpx
import polars as pl

from app.market_time import CN_TZ, cn_now, cn_today
from app.markets import cn_a_share_expr, is_cn_a_share_symbol

logger = logging.getLogger(__name__)

TX_KLINE_URL = "https://web.ifzq.gtimg.cn/appstock/app/newfqkline/get"
TX_QUOTE_URL = "https://qt.gtimg.cn/q="
DC_REPORT_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"

UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
TX_HEADERS = {"User-Agent": UA, "Referer": "https://gu.qq.com/"}
DC_HEADERS = {"User-Agent": UA, "Referer": "https://data.eastmoney.com/"}

KLINE_PAGE = 640
QUOTE_BATCH = 60
REQUEST_TIMEOUT = 10.0
MAX_RETRIES = 3
MAX_FAIL_RATIO = 0.10
MIN_FAIL_COUNT = 20
UNIVERSE_TTL = 86400

# 纯腾讯代码发现的候选号段（北交所已全面切换为 920 号段，实测现有 BJ 100% 为 920 开头）
_BOOTSTRAP_SH = ("600", "601", "603", "605", "688", "689")
_BOOTSTRAP_SZ = ("000", "001", "002", "003", "300", "301")
_BOOTSTRAP_BJ = ("920",)


def compute_adj_factors_from_bars(events: list[dict], bars_df: pl.DataFrame) -> pl.DataFrame:
    """用不复权日K close 批量计算 ex_factor = pre / post（共用同一公式实现）。

    events: [{"symbol", "date", "cash10"(每10股派息元), "bonus10"(每10股送转股)}]
    bars_df: [symbol, date, close]（不复权价）。
    pre 严格取除权日前一交易日（t < ex_date）收盘价：查询键取 ex_date - 1 自然日后做 backward asof。
    """
    if not events or bars_df is None or bars_df.is_empty():
        return pl.DataFrame()
    ev = pl.DataFrame(events).select(
        pl.col("symbol").cast(pl.Utf8),
        pl.col("date").cast(pl.Date).alias("ex_date"),
        pl.col("cash10").cast(pl.Float64),
        pl.col("bonus10").cast(pl.Float64),
    )
    ev = ev.with_columns(pl.col("ex_date").dt.offset_by("-1d").alias("_lookup_date")).sort(
        ["symbol", "_lookup_date"]
    )
    bars = (
        bars_df.select(
            pl.col("symbol").cast(pl.Utf8),
            pl.col("date").cast(pl.Date).alias("_bar_date"),
            pl.col("close").cast(pl.Float64).alias("_pre_close"),
        )
        .sort(["symbol", "_bar_date"])
        .unique(subset=["symbol", "_bar_date"], keep="last")
        .sort(["symbol", "_bar_date"])
    )
    joined = ev.join_asof(
        bars,
        left_on="_lookup_date",
        right_on="_bar_date",
        by="symbol",
        strategy="backward",
    )
    joined = joined.filter(pl.col("_pre_close").is_not_null() & (pl.col("_pre_close") > 0))
    if joined.is_empty():
        return pl.DataFrame()
    joined = joined.with_columns(
        (
            (pl.col("_pre_close") - pl.col("cash10") / 10.0)
            / (1.0 + pl.col("bonus10") / 10.0)
        ).alias("_post")
    ).filter(pl.col("_post") > 0)
    if joined.is_empty():
        return pl.DataFrame()
    return joined.select(
        pl.col("symbol"),
        pl.col("ex_date").alias("trade_date"),
        (pl.col("_pre_close") / pl.col("_post")).alias("ex_factor"),
    ).unique(subset=["symbol", "trade_date"], keep="last").sort(["symbol", "trade_date"])


def _vol_to_lots(volume: float, amount: float | None, low: float, high: float, symbol: str = "") -> float:
    """把腾讯成交量归一化为「手」。

    腾讯 newfqkline / qt.gtimg.cn 对科创板(688/689)返回的成交量单位是「股」，其余主板/创业板/北交所是「手」。
    不靠硬编码板块猜测唯一依据，而是用物理不变量 VWAP = 成交额/成交股数 必须落在当日 [low, high] 区间内：
    比较 volume 视作股 vs 视作手的两个 VWAP，唯一落区间者胜；成交额缺失等无法判别时才用板块规则兜底。
    """
    if volume <= 0:
        return volume
    is_star = symbol.upper().startswith(("688", "689"))
    if amount is None or amount <= 0 or low <= 0 or high <= 0:
        return volume / 100.0 if is_star else volume
    vwap_shares = amount / volume
    vwap_lots = amount / (volume * 100.0)
    ok_shares = (low * 0.95 <= vwap_shares <= high * 1.05)
    ok_lots = (low * 0.95 <= vwap_lots <= high * 1.05)
    if ok_lots and not ok_shares:
        return volume
    if ok_shares and not ok_lots:
        return volume / 100.0
    return volume / 100.0 if is_star else volume


class CnHttpConfig:
    datasets: ClassVar[dict] = {"daily": True, "realtime": True, "adj_factor": True}


def _to_tx_code(symbol: str) -> str:
    s = (symbol or "").strip().lower()
    if len(s) == 8 and s[:2] in ("sh", "sz", "bj") and s[2:].isdigit():
        return s
    code, sep, suffix = (symbol or "").strip().upper().partition(".")
    mp = {"SH": "sh", "SZ": "sz", "BJ": "bj"}
    if not sep or suffix not in mp or not code.isdigit() or len(code) != 6:
        raise ValueError(f"cnhttp 仅支持沪深京代码(600000.SH/000001.SZ/920344.BJ)，得到: {symbol!r}")
    return mp[suffix] + code


def _from_tx_code(tcode: str) -> str:
    t = tcode.strip().lower()
    return f"{t[2:]}.{t[:2].upper()}"


def _as_date(v) -> date:
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    return date.fromisoformat(str(v)[:10])


def _f(val, default: float = 0.0) -> float:
    try:
        if val in (None, "", "-"):
            return default
        return float(val)
    except (TypeError, ValueError):
        return default


def _quote_amount_yuan(parts: list[str]) -> float | None:
    """腾讯快照精确成交额(元)：parts[35] 形如 'price/vol/amount_yuan'。"""
    if len(parts) > 35 and parts[35]:
        seg = parts[35].split("/")
        if len(seg) >= 3 and seg[2].strip().isdigit():
            return float(seg[2].strip())
    if len(parts) > 37 and parts[37] not in (None, ""):
        return _f(parts[37]) * 10000.0
    return None


def _quote_ts_ms(raw_ts: str) -> int | None:
    try:
        dt = datetime.strptime(raw_ts.strip(), "%Y%m%d%H%M%S").replace(tzinfo=CN_TZ)
        return int(dt.timestamp() * 1000)
    except (ValueError, AttributeError):
        return None


class CnHttpProvider:
    name = "cnhttp"
    builtin = True

    def __init__(self, max_workers: int = 6, min_instruments: int = 4000) -> None:
        self.config = CnHttpConfig()
        self._max_workers = max_workers
        self._min_instruments = min_instruments
        self._tx_client = httpx.Client(
            headers=TX_HEADERS,
            timeout=REQUEST_TIMEOUT,
            limits=httpx.Limits(max_connections=max_workers + 4, max_keepalive_connections=max_workers + 4),
        )
        self._dc_client = httpx.Client(
            headers=DC_HEADERS,
            timeout=REQUEST_TIMEOUT,
            limits=httpx.Limits(max_connections=4, max_keepalive_connections=4),
        )
        self._lock = threading.Lock()
        self._universe_symbols: list[str] | None = None
        self._universe_at = 0.0
        self.last_failed_symbols: list[str] = []
        self.last_failed_errors: list[str] = []

    def close(self) -> None:
        for client in (self._tx_client, self._dc_client):
            with contextlib.suppress(Exception):
                client.close()

    # ------------------------------------------------------------------
    # HTTP 基础请求（失败重试后抛异常，绝不吞错返回 None）
    # ------------------------------------------------------------------
    def _get_json(self, client: httpx.Client, url: str, params: dict) -> dict:
        last_err: Exception | None = None
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                resp = client.get(url, params=params)
                resp.raise_for_status()
                data = resp.json()
                if not isinstance(data, dict):
                    raise ValueError(f"响应 JSON 非对象: {type(data).__name__}")
                return data
            except (httpx.HTTPError, ValueError) as e:
                last_err = e
                if attempt < MAX_RETRIES:
                    time.sleep(0.3 * attempt)
        raise RuntimeError(f"cnhttp 请求失败 {url}: {last_err}")

    def _get_text(self, client: httpx.Client, url: str) -> str:
        last_err: Exception | None = None
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                resp = client.get(url)
                resp.raise_for_status()
                return resp.content.decode("gbk", errors="replace")
            except httpx.HTTPError as e:
                last_err = e
                if attempt < MAX_RETRIES:
                    time.sleep(0.3 * attempt)
        raise RuntimeError(f"cnhttp 文本请求失败 {url}: {last_err}")

    # ------------------------------------------------------------------
    # 日K（腾讯 newfqkline 不复权 day，游标翻页）
    # ------------------------------------------------------------------
    def _fetch_daily_rows_one(
        self, symbol: str, start_date: date, end_date: date, exclude_unfinished_today: bool
    ) -> list[dict]:
        tcode = _to_tx_code(symbol)
        today = cn_today()
        allow_today_bar = end_date >= today and (
            not exclude_unfinished_today or cn_now().time() >= dt_time(15, 0)
        )
        rows: list[dict] = []
        cursor_end = end_date
        for _ in range(20):  # 20×640 根 ≈ 50 年安全上限
            param = f"{tcode},day,,{cursor_end.isoformat()},{KLINE_PAGE},"
            payload = self._get_json(self._tx_client, TX_KLINE_URL, {"param": param})
            data = payload.get("data")
            if not isinstance(data, dict):
                raise ValueError(f"{tcode} 日K响应 data 非对象（可能触发限流或无效代码）")
            node = data.get(tcode)
            if not isinstance(node, dict):
                raise ValueError(f"{tcode} 日K响应缺少标的节点")
            bars = node.get("day")
            if bars is None:
                bars = node.get("qfqday")
            if not isinstance(bars, list):
                raise ValueError(f"{tcode} 日K day 字段非列表")

            oldest: date | None = None
            for b in bars:
                if not isinstance(b, (list, tuple)) or len(b) < 6:
                    continue
                d = date.fromisoformat(str(b[0])[:10])
                if oldest is None or d < oldest:
                    oldest = d
                if d < start_date or d > end_date:
                    continue
                if d == today and not allow_today_bar:
                    continue
                o, c, h, lo, vol = _f(b[1]), _f(b[2]), _f(b[3]), _f(b[4]), _f(b[5])
                if min(o, c, h, lo) <= 0:
                    continue
                if h < max(o, c, lo) - 1e-6 or lo > min(o, c, h) + 1e-6:
                    continue
                amt = None
                if len(b) >= 9 and b[8] not in (None, "", "-"):
                    amt = _f(b[8], default=-1.0)
                    amt = amt * 10000.0 if amt >= 0 else None
                rows.append({
                    "symbol": symbol, "date": d,
                    "open": o, "high": h, "low": lo, "close": c,
                    "volume": _vol_to_lots(vol, amt, lo, h, symbol),  # 统一手
                    "amount": amt,
                })
            if not bars or oldest is None or oldest <= start_date or len(bars) < KLINE_PAGE:
                break
            cursor_end = oldest - timedelta(days=1)
            if cursor_end < start_date:
                break

        rows.sort(key=lambda r: r["date"])
        return rows

    def get_daily(
        self, symbols, start_time, end_time, asset_type="stock", on_chunk_done=None
    ) -> pl.DataFrame:
        syms = list(dict.fromkeys(str(s).strip().upper() for s in (symbols or []) if str(s).strip()))
        end_date = _as_date(end_time) if end_time is not None else cn_today()
        start_date = _as_date(start_time) if start_time is not None else end_date - timedelta(days=365)
        if start_date > end_date:
            raise ValueError(f"cnhttp get_daily start_date({start_date}) > end_date({end_date})")

        self.last_failed_symbols = []
        self.last_failed_errors = []
        if not syms:
            return pl.DataFrame()

        results: dict[int, list[dict]] = {}
        failed: list[str] = []
        errors: list[str] = []
        with ThreadPoolExecutor(max_workers=self._max_workers, thread_name_prefix="cnhttp-daily") as ex:
            fut_map = {
                ex.submit(self._fetch_daily_rows_one, s, start_date, end_date, True): (i, s)
                for i, s in enumerate(syms)
            }
            for done, fut in enumerate(as_completed(fut_map), start=1):
                i, s = fut_map[fut]
                try:
                    results[i] = fut.result()
                except Exception as e:
                    failed.append(s)
                    if len(errors) < 5:
                        errors.append(f"{s}: {e}")
                if on_chunk_done and (done % 50 == 0 or done == len(syms)):
                    on_chunk_done(done, len(syms))

        self.last_failed_symbols = sorted(failed)
        self.last_failed_errors = errors
        max_fail = max(MIN_FAIL_COUNT, int(len(syms) * MAX_FAIL_RATIO))
        if len(failed) > max_fail:
            raise RuntimeError(
                f"cnhttp 日K失败标的超阈值: {len(failed)}/{len(syms)}，样例: {'; '.join(errors[:5])}"
            )
        if failed:
            logger.warning(
                "cnhttp 日K部分标的失败: %d/%d (样例: %s)",
                len(failed), len(syms), errors[:3],
            )

        all_rows: list[dict] = []
        for i in range(len(syms)):
            all_rows.extend(results.get(i) or [])
        if not all_rows:
            return pl.DataFrame()
        df = pl.DataFrame(all_rows)
        return df.select(
            pl.col("symbol").cast(pl.Utf8),
            pl.col("date").cast(pl.Date),
            pl.col("open").cast(pl.Float64),
            pl.col("high").cast(pl.Float64),
            pl.col("low").cast(pl.Float64),
            pl.col("close").cast(pl.Float64),
            pl.col("volume").cast(pl.Float64),
            pl.col("amount").cast(pl.Float64, strict=False),
        )

    # ------------------------------------------------------------------
    # 实时快照（腾讯 qt.gtimg.cn 批量，60 只/批，含核心指数）
    # ------------------------------------------------------------------
    def _candidate_symbols_from_local(self) -> list[str]:
        from app.config import settings

        inst_path = settings.data_dir / "instruments" / "instruments.parquet"
        if inst_path.exists():
            try:
                df = pl.read_parquet(inst_path, columns=["symbol"])
                df = df.filter(cn_a_share_expr("symbol"))
                return sorted(set(df["symbol"].to_list()))
            except Exception as e:
                logger.warning("cnhttp 读取本地维表代码失败: %s", e)
        return []

    def _parse_quotes_text(self, text: str, valid_symbols: set[str] | None = None) -> list[dict]:
        records: list[dict] = []
        for line in text.replace(";", "\n").splitlines():
            line = line.strip()
            if not line.startswith("v_") or '="' not in line:
                continue
            var_part = line.split("=", 1)[0][2:].strip()
            try:
                tcode = var_part.lower()
                symbol = _from_tx_code(tcode)
            except Exception:
                continue
            if valid_symbols is not None and symbol not in valid_symbols:
                continue
            payload = line.split('"')[1] if '"' in line else ""
            parts = payload.split("~")
            if len(parts) < 49:
                continue
            price = _f(parts[3])
            prev = _f(parts[4])
            if price <= 0:
                continue
            high, low = _f(parts[33], price), _f(parts[34], price)
            open_p = _f(parts[5], price)
            change = price - prev
            tr_raw = _f(parts[38], default=-1.0) if len(parts) > 38 else -1.0
            vol_lots = _vol_to_lots(_f(parts[6]), _quote_amount_yuan(parts), low, high, symbol)
            rec = {
                "symbol": symbol,
                "name": parts[1].strip(),
                "last_price": price,
                "prev_close": prev,
                "open": open_p,
                "high": high,
                "low": low,
                "volume": vol_lots,                   # 统一手（科创板原始为股）
                "amount": _quote_amount_yuan(parts),  # 元
                "change_amount": change,
                "change_pct": (change / prev) if prev > 0 else 0.0,
                "amplitude": ((high - low) / prev) if prev > 0 else 0.0,
                "timestamp": _quote_ts_ms(parts[30]),
            }
            # 实时入口 turnover_rate 契约是小数制，quote_service 内部再 ×100 成百分数
            if tr_raw >= 0:
                rec["turnover_rate"] = tr_raw / 100.0
            records.append(rec)
        return records

    def _quote_symbols_batched(self, symbols: list[str]) -> list[dict]:
        records: list[dict] = []
        failed_batches = 0
        total_batches = max(1, (len(symbols) + QUOTE_BATCH - 1) // QUOTE_BATCH)
        for i in range(0, len(symbols), QUOTE_BATCH):
            chunk = symbols[i:i + QUOTE_BATCH]
            qcodes = ",".join(_to_tx_code(s) for s in chunk)
            try:
                text = self._get_text(self._tx_client, f"{TX_QUOTE_URL}{qcodes}")
                records.extend(self._parse_quotes_text(text))
            except Exception as e:
                failed_batches += 1
                logger.warning("cnhttp 批量快照失败 (%s): %s", chunk[:3], e)
            time.sleep(0.02)
        if failed_batches > max(2, int(total_batches * 0.05)):
            raise RuntimeError(
                f"cnhttp 实时快照失败批次过多: {failed_batches}/{total_batches}"
            )
        return records

    def probe_realtime(self) -> tuple[bool, str | None]:
        """开启实时前的快速探针（3 只高流动性标的，约 0.2 秒出结果）。"""
        try:
            recs = self._quote_symbols_batched(["600000.SH", "000001.SZ", "300750.SZ"])
            if recs:
                return True, None
            return False, "腾讯实时快照探测返回 0 条有效行情"
        except Exception as e:
            return False, f"腾讯实时行情探测失败: {e}"

    def get_realtime(self) -> list[dict]:
        universe = self._universe_symbols
        if not universe or time.monotonic() - self._universe_at > UNIVERSE_TTL:
            syms = self._candidate_symbols_from_local()
            if not syms:
                syms = [r["symbol"] for r in self.get_instruments("stock")]
            universe = syms
            self._universe_symbols = universe
            self._universe_at = time.monotonic()

        from app.services import preferences

        index_syms = [
            s for s in (preferences.get_realtime_index_symbols() or [])
            if str(s).strip().upper().endswith((".SH", ".SZ"))
        ]
        combined = list(dict.fromkeys(list(universe) + index_syms))
        records = self._quote_symbols_batched(combined)
        if not records:
            raise RuntimeError("腾讯实时快照返回 0 条有效行情，判定拉取失败")
        return records

    # ------------------------------------------------------------------
    # 标的维表（纯腾讯批量快照拿精确股本与涨跌停价；本地代码池优先 + 号段探测补新股）
    # ------------------------------------------------------------------
    @staticmethod
    def _bootstrap_candidates() -> list[str]:
        cands: list[str] = []
        for prefix in _BOOTSTRAP_SH:
            cands.extend(f"{prefix}{i:03d}.SH" for i in range(1000))
        for prefix in _BOOTSTRAP_SZ:
            cands.extend(f"{prefix}{i:03d}.SZ" for i in range(1000))
        for prefix in _BOOTSTRAP_BJ:
            cands.extend(f"{prefix}{i:03d}.BJ" for i in range(1000))
        return sorted(cands)

    def get_instruments(self, asset_type="stock") -> list[dict]:
        candidates = self._candidate_symbols_from_local()
        if len(candidates) < 5000:
            # 本地代码池缺失或不完整时用纯腾讯批量报价探测号段补全（含新股）
            candidates = sorted(set(candidates) | set(self._bootstrap_candidates()))

        # 复用 _parse_quotes_text 只解析合法 A 股股票，同时需要股本/涨停价字段，单独解析保留完整字段
        raw_rows: list[dict] = []
        failed_batches = 0
        for i in range(0, len(candidates), QUOTE_BATCH):
            chunk = candidates[i:i + QUOTE_BATCH]
            qcodes = ",".join(_to_tx_code(s) for s in chunk)
            try:
                text = self._get_text(self._tx_client, f"{TX_QUOTE_URL}{qcodes}")
            except Exception:
                failed_batches += 1
                continue
            for line in text.replace(";", "\n").splitlines():
                line = line.strip()
                if not line.startswith("v_") or '"' not in line:
                    continue
                var_part = line.split("=", 1)[0][2:].strip().lower()
                try:
                    symbol = _from_tx_code(var_part)
                except Exception:
                    continue
                if not is_cn_a_share_symbol(symbol):
                    continue
                parts = line.split('"')[1].split("~")
                if len(parts) < 74:
                    continue
                price = _f(parts[3])
                prev = _f(parts[4])
                limit_up_val = _f(parts[47], default=0.0)
                limit_down_val = _f(parts[48], default=0.0)
                # 已摘牌退市股腾讯仍缓存历史收盘价(price>0)，但当日涨跌停价为 -1/0 且时间戳是历史日期。
                # 保留：有正涨跌停价的挂牌/停牌股，或时间戳属于今日的新上市标的（盘前首日限价尚未下发）。
                quote_day = parts[30][:8] if len(parts) > 30 and len(parts[30]) >= 8 else ""
                is_today_quote = quote_day == cn_today().strftime("%Y%m%d")
                has_valid_limit = limit_up_val > 0 and limit_down_val > 0
                if price <= 0 or prev <= 0 or not (has_valid_limit or is_today_quote):
                    continue
                code, suffix = symbol.split(".")
                total_shares = int(_f(parts[73])) or None
                float_shares = int(_f(parts[72])) or None
                limit_up = limit_up_val
                limit_down = limit_down_val
                raw_rows.append({
                    "symbol": symbol,
                    "name": parts[1].strip(),
                    "code": code,
                    "exchange": suffix,
                    "region": "cn",
                    "type": "stock",
                    "ext": {
                        "listing_date": None,
                        "total_shares": float(total_shares) if total_shares else None,
                        "float_shares": float(float_shares) if float_shares else None,
                        "tick_size": 0.01,
                        "limit_up": limit_up,
                        "limit_down": limit_down,
                    },
                })
            time.sleep(0.02)

        if failed_batches > 5:
            raise RuntimeError(f"cnhttp 维表同步快照批次失败过多: {failed_batches} 批")
        if len(raw_rows) < self._min_instruments:
            raise RuntimeError(f"cnhttp 维表有效 A 股标的仅 {len(raw_rows)} 只，低于安全阈值，拒绝覆盖")
        raw_rows.sort(key=lambda r: r["symbol"])
        self._universe_symbols = [r["symbol"] for r in raw_rows]
        self._universe_at = time.monotonic()
        return raw_rows

    # ------------------------------------------------------------------
    # 除权因子（东财分红送配明细 + 腾讯不复权前收盘 pre 精确计算 pre/post）
    # ------------------------------------------------------------------
    def _fetch_bonus_events(
        self, start_date: date, end_date: date
    ) -> list[dict]:
        events: list[dict] = []
        page_size = 500
        page_number = 1
        total_pages = 1
        while page_number <= total_pages and page_number <= 500:
            params = {
                "sortColumns": "EX_DIVIDEND_DATE",
                "sortTypes": "1",
                "pageSize": str(page_size),
                "pageNumber": str(page_number),
                "reportName": "RPT_SHAREBONUS_DET",
                "columns": "SECUCODE,SECURITY_CODE,EX_DIVIDEND_DATE,PRETAX_BONUS_RMB,BONUS_RATIO,IT_RATIO,ASSIGN_PROGRESS",
                "filter": f"(EX_DIVIDEND_DATE>='{start_date.isoformat()}')(EX_DIVIDEND_DATE<='{end_date.isoformat()}')",
            }
            payload = self._get_json(self._dc_client, DC_REPORT_URL, params)
            if not payload.get("success"):
                raise RuntimeError(f"东财分红报表返回失败: {payload.get('message')}")
            result = payload.get("result") or {}
            rows = result.get("data") or []
            total_pages = int(result.get("pages") or (1 if rows else 0))
            for r in rows:
                if r.get("ASSIGN_PROGRESS") != "实施分配":
                    continue
                ex_raw = r.get("EX_DIVIDEND_DATE")
                if not ex_raw:
                    continue
                secu = str(r.get("SECUCODE") or "").strip().upper()
                if not is_cn_a_share_symbol(secu):
                    continue
                d = date.fromisoformat(str(ex_raw)[:10])
                if not (start_date <= d <= end_date):
                    continue
                cash10 = _f(r.get("PRETAX_BONUS_RMB"), 0.0)
                song10 = _f(r.get("BONUS_RATIO"), 0.0)
                zhuan10 = _f(r.get("IT_RATIO"), 0.0)
                events.append({
                    "symbol": secu, "date": d,
                    "cash10": cash10, "bonus10": song10 + zhuan10,
                })
            page_number += 1
            time.sleep(0.05)
        return events

    def get_adj_factors(
        self, symbols, start_time, end_time, asset_type="stock", on_chunk_done=None
    ) -> pl.DataFrame:
        if asset_type == "etf":
            logger.info("cnhttp 除权数据源仅覆盖 A 股个股，ETF 除权返回空（不伪造）")
            return pl.DataFrame()
        start_date = _as_date(start_time) if start_time is not None else date(1990, 1, 1)
        end_date = _as_date(end_time) if end_time is not None else cn_today()
        allowed = {str(s).strip().upper() for s in (symbols or []) if str(s).strip()}
        if not allowed or start_date > end_date:
            return pl.DataFrame()

        events = self._fetch_bonus_events(start_date, end_date)
        by_symbol: dict[str, list[dict]] = {}
        for ev in events:
            if ev["symbol"] in allowed:
                by_symbol.setdefault(ev["symbol"], []).append(ev)

        affected_syms = sorted(by_symbol.keys())
        self.last_failed_symbols = []
        if not affected_syms:
            return pl.DataFrame()

        # 只需要为窗口内真有除权事件的股票拉前收盘价（日常增量通常几十~几百只，秒级完成）
        fetch_start = min(ev["date"] for ev in events if ev["symbol"] in allowed) - timedelta(days=45)
        bar_rows: list[dict] = []
        failed: list[str] = []
        with ThreadPoolExecutor(max_workers=self._max_workers, thread_name_prefix="cnhttp-adj") as ex:
            fut_map = {
                ex.submit(
                    self._fetch_daily_rows_one,
                    sym,
                    fetch_start,
                    end_date,
                    False,
                ): sym
                for sym in affected_syms
            }
            for done, fut in enumerate(as_completed(fut_map), start=1):
                sym = fut_map[fut]
                try:
                    bar_rows.extend(fut.result())
                except Exception as e:
                    failed.append(sym)
                    logger.warning("cnhttp 除权计算拉取 %s 日K失败: %s", sym, e)
                if on_chunk_done and (done % 20 == 0 or done == len(affected_syms)):
                    on_chunk_done(done, len(affected_syms))

        if len(failed) > max(MIN_FAIL_COUNT, int(len(affected_syms) * MAX_FAIL_RATIO)):
            raise RuntimeError(
                f"cnhttp 除权计算前收盘价失败标的超阈值: {len(failed)}/{len(affected_syms)}"
            )
        self.last_failed_symbols = sorted(failed)

        # 过滤掉拉取失败标的的事件，不把缺 pre 的事件静默当成功
        failed_set = set(failed)
        ok_events = [ev for ev in events if ev["symbol"] not in failed_set]
        result_df = compute_adj_factors_from_bars(ok_events, pl.DataFrame(bar_rows)) if bar_rows else pl.DataFrame()
        return result_df

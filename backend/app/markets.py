"""市场注册表 — cn / hk / us 市场元数据的单一事实来源。

方案 A 多市场改造的地基：所有「市场特化」判断（symbol 归属、交易时段、
涨跌停、T+N、费率、交易单位）都从这里取，避免各模块各自硬编码。

设计原则（对齐 CONTRIBUTING.md 的数据契约规范）:
  - 交易时段统一按北京时间显式判断，服务器时区不参与业务逻辑。
  - 涨跌停/连板是 A 股专属概念，港美股恒为「无涨跌停」。
  - symbol 格式: A 股 600000.SH / 000001.SZ / 920344.BJ，港股 00700.HK，美股 AAPL.US，
    加密货币 BTCUSDT.CRYPTO（币安现货交易对）。
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from datetime import time as dt_time

CN_TZ = timezone(timedelta(hours=8))

MARKET_CN = "cn"
MARKET_HK = "hk"
MARKET_US = "us"
MARKET_CRYPTO = "crypto"

# symbol 后缀 → 市场
_SUFFIX_MAP = {
    ".SH": MARKET_CN,
    ".SZ": MARKET_CN,
    ".BJ": MARKET_CN,
    ".HK": MARKET_HK,
    ".US": MARKET_US,
    ".CRYPTO": MARKET_CRYPTO,
}

# 市场列表（管道/API 枚举用）
ALL_MARKETS = [MARKET_CN, MARKET_HK, MARKET_US, MARKET_CRYPTO]

# 加密货币常见计价资产（normalize_symbol 的币对识别白名单）
_CRYPTO_QUOTE_ASSETS = ("USDT", "USDC", "FDUSD", "BUSD", "DAI", "TRY", "BTC", "ETH", "BNB")


@dataclass(frozen=True)
class MarketMeta:
    market: str
    label: str                     # 中文名
    exchanges: tuple[str, ...]     # TickFlow exchange 代码
    t_plus: int                    # 0 = T+0, 1 = T+1
    stamp_tax: float               # 印花税率（cn 卖出单边 0.05%；hk 双边 0.1%；us 无）
    stamp_tax_double_sided: bool   # 印花税是否买卖双边都收（hk 是）
    lot_size: int                  # 最小交易单位（股/手）
    price_round: float             # 价格精度
    has_limit: bool                # 是否有涨跌停
    default_limit_pct: float | None  # 默认涨跌幅 %（cn 占位 10，实际按板块；港美股 None）
    # 交易时段（北京时间，24h 制）。跨午夜时段用 end < start 表示（美股）。
    sessions: tuple[tuple[dt_time, dt_time], ...]
    fractional: bool = False       # 是否允许零碎数量成交（加密货币 True，股票 False）


_META: dict[str, MarketMeta] = {
    MARKET_CN: MarketMeta(
        market=MARKET_CN, label="A股", exchanges=("SH", "SZ", "BJ"),
        t_plus=1, stamp_tax=0.0005, stamp_tax_double_sided=False,
        lot_size=100, price_round=0.01, has_limit=True, default_limit_pct=10.0,
        sessions=((dt_time(9, 30), dt_time(11, 30)), (dt_time(13, 0), dt_time(15, 0))),
    ),
    MARKET_HK: MarketMeta(
        market=MARKET_HK, label="港股", exchanges=("HK",),
        t_plus=0, stamp_tax=0.001, stamp_tax_double_sided=True,
        lot_size=100, price_round=0.01, has_limit=False, default_limit_pct=None,
        sessions=((dt_time(9, 30), dt_time(12, 0)), (dt_time(13, 0), dt_time(16, 0))),
    ),
    MARKET_US: MarketMeta(
        market=MARKET_US, label="美股", exchanges=("US",),
        t_plus=0, stamp_tax=0.0, stamp_tax_double_sided=False,
        lot_size=1, price_round=0.01, has_limit=False, default_limit_pct=None,
        # 美东 9:30-16:00 → 北京 21:30-04:00（夏令时）/ 22:30-05:00（冬令时），取两者并集
        sessions=((dt_time(21, 30), dt_time(4, 0)), (dt_time(22, 30), dt_time(5, 0))),
    ),
    MARKET_CRYPTO: MarketMeta(
        market=MARKET_CRYPTO, label="加密", exchanges=("BINANCE",),
        t_plus=0, stamp_tax=0.0, stamp_tax_double_sided=False,
        lot_size=1, price_round=0.0001, has_limit=False, default_limit_pct=None,
        # 加密货币支持零碎数量成交（如 0.001 BTC），无整手概念
        fractional=True,
        # 7x24 全年无休：单时段近似覆盖全天（is_trading_now 只看当天时段，无星期概念）
        sessions=((dt_time(0, 0), dt_time(23, 59, 59)),),
    ),
}


def get_market(market: str) -> MarketMeta:
    meta = _META.get(market)
    if meta is None:
        raise ValueError(f"未知市场: {market}（可选: {ALL_MARKETS}）")
    return meta


def market_of(symbol: str) -> str:
    """从 symbol 后缀解析市场。600000.SH → cn，00700.HK → hk，AAPL.US → us。

    入参先 strip：带首尾空白的 symbol 会导致 endswith 后缀匹配失败并错误
    兜底（" 600000.SH " 曾被判为 us），且与 normalize_symbol 的行为不一致。
    """
    s = symbol.strip().upper()
    for suffix, market in _SUFFIX_MAP.items():
        if s.endswith(suffix):
            return market
    # 无后缀兜底: 6/9 开头→沪(A股)，其他数字→深(A股)，字母→美股
    code = s.split(".")[0]
    if code and code[0].isdigit():
        return MARKET_CN
    return MARKET_US


def normalize_symbol(symbol: str) -> str:
    """把外部常见写法归一化为项目符号。如 hk00700→00700.HK、AAPL→AAPL.US。"""
    s = symbol.strip().upper()
    if s.startswith("HK"):
        return s[2:].zfill(5) + ".HK"
    if s.startswith("US"):
        return s[2:] + ".US"
    if s.startswith(("SH", "SZ", "BJ")) and len(s) > 2:
        code = s[2:]
        if code.isdigit():
            return code + "." + s[:2]
    if s.endswith((".SH", ".SZ", ".BJ", ".HK", ".US", ".CRYPTO")):
        return s
    # 加密货币交易对: BTC-USDT / BTC/USDT / 1000PEPE-USDT → BTCUSDT.CRYPTO。
    # quote 端必须属于已知计价资产, 否则 BRK-B / HEI-A(美股A/B类股) 会被误判成 crypto。
    for sep in ("-", "/"):
        if sep in s:
            base, _, quote = s.partition(sep)
            if base and quote in _CRYPTO_QUOTE_ASSETS:
                return base + quote + ".CRYPTO"
    if s.isdigit():
        # 纯数字 A 股代码 → 交易所后缀。
        # 北交所必须先判: 920xxx 与沪市 B 股 900xxx 同以 "9" 开头, 若先走
        # 6/9 规则会把 920344 错配成 920344.SH。8xxxxx(83/87/88 新三板转板)
        # 与 4xxxxx(430xxx) 同属北交所, 沪深两市无此号段。
        # 号段口径与本模块 market_limit_pct 委托的 app.price_limits 保持一致。
        if s.startswith(("920", "8", "4")):
            return s + ".BJ"
        return s + (".SH" if s.startswith(("6", "9")) else ".SZ")
    # 裸币安交易对: BTCUSDT / DOGEUSDC（全字母且以计价资产结尾）→ .CRYPTO。
    # 必须先于美股兜底, 否则 BTCUSDT 会被误判为美股。
    if s.isalpha() and len(s) > 4 and any(s.endswith(q) and len(s) > len(q) for q in _CRYPTO_QUOTE_ASSETS):
        return s + ".CRYPTO"
    return s + ".US"


# A 股股票代码号段（严格区分股票与 ETF/指数/基金/B股/债券）
_CN_STOCK_PREFIXES: dict[str, tuple[str, ...]] = {
    "SH": ("600", "601", "603", "605", "688", "689"),
    "SZ": ("000", "001", "002", "003", "300", "301"),
    "BJ": ("43", "83", "87", "920"),
}


def is_cn_a_share_symbol(symbol: str) -> bool:
    """是否沪深京 A 股股票代码（600000.SH / 000001.SZ / 920344.BJ）。

    排除 .CRYPTO/.HK/.US，也排除 000001.SH 上证指数、510300.SH ETF、
    900xxx B 股等同样带 SH/SZ 后缀的非股票标的。
    """
    s = (symbol or "").strip().upper()
    code, sep, suffix = s.partition(".")
    if not sep or len(code) != 6 or not code.isdigit():
        return False
    prefixes = _CN_STOCK_PREFIXES.get(suffix)
    return bool(prefixes) and code.startswith(prefixes)


def cn_a_share_expr(col: str = "symbol"):
    """`is_cn_a_share_symbol` 对应的 Polars 向量化表达式（供 LazyFrame 下推过滤）。"""
    import polars as pl

    c = pl.col(col).str.to_uppercase()
    p3 = c.str.slice(0, 3)
    p2 = c.str.slice(0, 2)
    return (
        (c.str.ends_with(".SH") & p3.is_in(["600", "601", "603", "605", "688", "689"]))
        | (c.str.ends_with(".SZ") & p3.is_in(["000", "001", "002", "003", "300", "301"]))
        | (c.str.ends_with(".BJ") & (p2.is_in(["43", "83", "87"]) | p3.is_in(["920"])))
    )


def exchanges_for(market: str) -> list[str]:
    return list(get_market(market).exchanges)


# ── 交易时段（北京时间）──────────────────────────────────────────────
def _dt_in_session(t: dt_time, session: tuple[dt_time, dt_time]) -> bool:
    start, end = session
    if end > start:  # 同一天内
        return start <= t < end
    # 跨午夜（美股）
    return t >= start or t < end


def is_trading_now(market: str, dt: datetime | None = None) -> bool:
    """当前（北京时间）是否处于该市场交易时段。"""
    meta = get_market(market)
    dt = dt or datetime.now(CN_TZ)
    return any(_dt_in_session(dt.time(), s) for s in meta.sessions)


def trading_session_label(market: str) -> str:
    meta = get_market(market)
    parts = []
    for start, end in meta.sessions:
        parts.append(f"{start.strftime('%H:%M')}-{end.strftime('%H:%M')}")
    return " / ".join(parts)


# ── 涨跌停 / 连板（A 股专属）────────────────────────────────────────
def has_limit(market: str) -> bool:
    return get_market(market).has_limit


def market_limit_pct(
    symbol: str,
    name: str | None = None,
    *,
    trade_date: date | None = None,
) -> float | None:
    """市场级涨跌幅上限（百分比）。港美股恒 None（无涨跌停）。

    A 股规则不在此处重复实现, 而是委托 app.price_limits —— 它是全仓库
    涨跌停口径的单一事实源(指标流水线/回测/API 都用它)。此前这里维护了一份
    平行实现, 与 price_limits 有两处口径矛盾:

    1. ST 判定放在板块判定之前无条件返回 5%, 而 price_limits 的口径是
       「仅主板 ST 降到 5%, 创业板/科创板 ST 仍保持 20%」;
    2. 板块前缀用 ("30", "68") 粗匹配, 而 price_limits 精确到
       (300, 301, 688, 689)。

    另外 price_limits 有 MAIN_BOARD_ST_LIMIT_CHANGE_DATE 时间切换(该日之后
    主板 ST 不再降 5%), 这里必须透传 trade_date 才能得到正确结果。
    trade_date 省略时按"当前规则"解释, 即取今日。

    返回百分比(10.0 表示 10%), 与 price_limits 的小数口径(0.10)不同,
    保持本函数原有的百分比约定不变。
    """
    market = market_of(symbol)
    if not has_limit(market):
        return None
    # 延迟导入: price_limits 依赖 numpy/polars, 而本模块是被广泛引用的轻量
    # 元数据注册表, 遵循仓库既有的函数内导入惯例。
    from app.price_limits import is_risk_warning_name, price_limit_pct

    return price_limit_pct(
        symbol,
        trade_date if trade_date is not None else datetime.now(CN_TZ).date(),
        is_risk_warning=is_risk_warning_name(name),
    ) * 100


# ── 交易费用（回测撮合用）───────────────────────────────────────────
def stamp_tax_for(market: str) -> float:
    return get_market(market).stamp_tax


def stamp_tax_double_sided(market: str) -> bool:
    return get_market(market).stamp_tax_double_sided


def lot_size_for(market: str) -> int:
    return get_market(market).lot_size


def allows_fractional(market: str) -> bool:
    """是否允许零碎数量成交（加密货币 True）。回测撮合据此跳过整手取整。"""
    return get_market(market).fractional

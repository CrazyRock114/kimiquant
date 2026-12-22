# 数据源插件开发指南

数据源插件是可选的行情数据来源(stock-sdk、akshare 等),作为独立模块放在
`backend/app/plugins/` 下。用户**手动安装依赖**后才可用(开发模式);不安装完全不影响主功能。

> ⚠️ **Docker 默认不打包 stock-sdk**(合规考虑:它抓取第三方财经网站接口,存在版权与反爬风险)。如需在 Docker 中启用,构建时传 `--build-arg INCLUDE_STOCKSDK=1`,使用风险自负。下方"手动安装依赖"适用于开发模式及自定义 Docker 构建。

## 快速上手

一个插件 = 一个目录 + 一个 `plugin.yaml` 清单:

```
backend/app/plugins/<your_plugin>/
├── plugin.yaml          # 清单(必需)
├── provider.py          # Provider 实现(必需)
├── ...                  # 桥接/依赖文件(按需)
```

### plugin.yaml 字段

```yaml
name: my_source                          # 唯一标识, 只允许 [a-z0-9_], 也是 provider name
display_name: "我的数据源"                 # 设置页显示名
runtime: python                          # 运行时类型: node | python | none
entry: app.plugins.my_source.provider:MyProvider   # provider 类的导入路径
check: app.plugins.my_source.bridge:availability   # 可用性检测函数(可选)
datasets: [daily, adj_factor, minute, realtime]     # 支持的数据集
selectable: true                         # 可选(默认 true): 是否可作为全局数据源被用户选择;
                                         # false = 市场专用源(如 binance 仅供 crypto 市场路由),
                                         # 在设置页展示但不进入全局单选候选
description: "数据源描述"
install_hint: "pip install xxx"          # 未装依赖时显示的安装提示
```

### runtime 字段说明

| runtime | 含义 | 典型场景 |
|---|---|---|
| `python` | 纯 Python 依赖, `pip install` | akshare、tushare |
| `node` | 需要 Node.js 运行时, `npm install` | stock-sdk(Docker 默认不打包,见 [deployment.md](./deployment.md)) |

> stock-sdk 在 Docker 中默认不打包(合规考虑);如需启用,构建时传 `--build-arg INCLUDE_STOCKSDK=1`,开发模式下需手动 `npm install`。
| `none` | 无额外依赖 | 纯 HTTP API 源 |

`runtime` 字段当前仅用于 UI 展示, 实际依赖检测由 `check` 函数负责。

### check 函数

插件自己负责检测依赖是否已安装。后端启动时会调用此函数:

```python
# app/plugins/my_source/bridge.py
def availability() -> tuple[bool, str]:
    """返回 (是否可用, 原因)。不抛异常。"""
    try:
        import akshare  # noqa: F401
        return True, "ok"
    except ImportError:
        return False, "未安装 akshare, 运行: pip install akshare"
```

- **可用** → 插件注册进路由表, 设置页可切换
- **不可用** → 设置页显示插件卡片但灰显, 展示 `install_hint`

## Provider 接口契约

Provider 是一个普通 Python 类(无需继承基类), 实现以下方法签名。方法签名对齐
`GenericHTTPProvider`, 这样 services 层(kline_sync / quote_service 等)的路由逻辑
零改动即可路由到插件。

```python
class MyProvider:
    name = "my_source"
    builtin = True  # 标记为内置(不可被用户编辑/删除)

    def __init__(self):
        self.config = MyConfig()  # 需有 .datasets 属性(dict, key 是数据集名)

    def close(self) -> None:
        """清理资源(load_all 重建注册表时会调)。"""

    def get_daily(self, symbols, start_time, end_time, asset_type="stock", on_chunk_done=None) -> pl.DataFrame:
        """日K: 返回 schema [symbol, date, open, high, low, close, volume, amount]"""

    def get_adj_factors(self, symbols, start_time, end_time, asset_type="stock", on_chunk_done=None) -> pl.DataFrame:
        """除权因子: 返回 schema [symbol, trade_date, ex_factor]"""

    def get_minute(self, symbols, start_time, end_time, asset_type="stock", on_chunk_done=None, freq="1m") -> pl.DataFrame:
        """分钟K: 返回 schema [symbol, datetime, open, high, low, close, volume, amount]"""

    def get_realtime(self) -> list[dict]:
        """全市场实时快照: 返回 list[dict], 每行含 symbol/last_price/prev_close/open/high/low/volume"""

    def get_instruments(self, asset_type="stock") -> list[dict]:
        """标的维表(可选): 返回 tickflow Instrument 形状的行, 供 instrument_sync 复用 flatten"""
```

### config.datasets 的作用

`provider_has_dataset(name, dataset)` 通过 `dataset in provider.config.datasets` 判断。
这是 services 层路由的关键: 用户在设置页选了插件, 但某数据集未声明时, 该数据集
自动回退 TickFlow。

```python
class MyConfig:
    datasets = {"daily": ..., "realtime": ...}  # key 是数据集名, value 任意
```

## 现有插件参考

- **`backend/app/plugins/stocksdk/`** — Node 型插件, 通过 subprocess 桥接调用 stock-sdk
  - `bridge.py` — Python↔Node 桥接 + availability 检测
  - `bridge.mjs` — Node 端(并发池、重试、SDK 解析)
  - `provider.py` — Provider 实现(归一化、分批、错误降级)
- **`backend/app/plugins/binance/`** — 纯 HTTP 插件(runtime: none), 币安现货公开接口
  - `provider.py` — crypto 市场专用: 标的维表(exchangeInfo + 24hr 成交额 Top N)与日K(klines, UTC 自然日)
  - 由 crypto 市场管道按市场路由直接调用(`daily_pipeline.run_market_sync`),
    不走全局「日K数据源」偏好；crypto 无复权/分钟K, 只声明 `daily` 数据集
- **`backend/app/plugins/pytdx/`** — Python 插件(runtime: python), 通达信行情协议(沪深京A股)
  - `provider.py` — 实时快照/日K/分钟K/除权因子/标的维表; 券商服务器测速选优、
    列表分页空洞跳过(SH 第0页/SZ 6000-8999 恒空)、北交所维表回退项目 instruments
  - `bridge.py` — availability 依赖检测(pytdx + cryptography<46)
  - 依赖安装: `uv sync --extra pytdx` (Docker: `BACKEND_EXTRAS=pytdx`)
  - ⚠️ 协议为社区逆向实现(无官方规范), 合规与稳定性风险自负; 选为实时源可解锁实时行情开关

- **`backend/app/plugins/cnhttp/`** — Python 插件(runtime: python), A股免费 HTTPS 综合源(腾讯行情 + 东财除权)
  - `provider.py` — 日K走腾讯 `newfqkline/get` 不复权原始价(volume 统一手——科创板原始为股按 VWAP 区间不变量归一, amount=万元×10000=元, 游标翻页, 15:00 收盘前不返回当日未完成 bar);
    实时快照走腾讯 `qt.gtimg.cn` 批量接口(沪深京 A 股 + 核心指数, 精确成交额与毫秒时间戳, 含 `probe_realtime` 快速探针);
    标的维表经腾讯批量快照取精确总/流通股本与交易所涨跌停价, 剔除历史退市股(涨跌停价为 -1 的历史缓存报价);
    除权因子走东财数据中心 `RPT_SHAREBONUS_DET`(仅实施分配的现金分红/送股/转增, 不含配股), 由 `compute_adj_factors_from_bars`
    严格取除权日前一交易日不复权收盘计算 `pre / post`。日K/除权失败标的超阈值 fail-closed 抛错。
  - 无需第三方依赖(`httpx`), 无 Key, 不依赖 TCP 7709; `selectable: true`

## 路由机制(无需关心, 仅参考)

后端启动时, `loader.py` 的 `_load_builtin_plugins()` 扫描 `plugins/` 目录:
1. 读每个子目录的 `plugin.yaml`
2. 调 `check` 函数检测可用性
3. 可用 → 动态 import `entry` 指向的 Provider 类 → 注册进 `_PROVIDERS`
4. 不可用 → 记录状态, 设置页显示但不可切换

注册后, 插件和用户 YAML 自定义源走**完全相同的路由路径**(services 层的
`provider_has_dataset` / `get_provider` 调用), 无需额外集成代码。

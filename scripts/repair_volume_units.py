#!/usr/bin/env python3
"""修复存量 kline_daily 中科创板（688/689）成交量误以「股」入库为「手」口径的统一修复。

原理（与 cnhttp 插件 _vol_to_lots 同一规则）：
  腾讯接口对科创板返回 volume=股，其余板块 volume=手。以 VWAP=amount/股数 必须落在 [low*0.95, high*1.05]
  区间的不变量无歧义区分，统一归一为「手」，随后重算全量 enriched 恢复真实 turnover_rate / 量比。

运行前必须停止本地后端；完成后备份旧分区目录到 data/backup_volume_fix_*。
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import time
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "backend"))

from app.config import settings  # noqa: E402
from app.indicators.pipeline import run_pipeline  # noqa: E402


def _classify_expr() -> pl.Expr:
    vwap_sh = pl.col("amount") / pl.col("volume")
    vwap_lots = pl.col("amount") / (pl.col("volume") * 100.0)
    valid = (pl.col("volume") > 0) & (pl.col("amount") > 0) & (pl.col("low") > 0) & (pl.col("high") > 0)
    ok_sh = valid & (vwap_sh >= pl.col("low") * 0.95) & (vwap_sh <= pl.col("high") * 1.05)
    ok_l = valid & (vwap_lots >= pl.col("low") * 0.95) & (vwap_lots <= pl.col("high") * 1.05)
    is_star = pl.col("symbol").str.starts_with("688") | pl.col("symbol").str.starts_with("689")
    return (
        pl.when(ok_l & ~ok_sh).then(pl.lit("lots"))
        .when(ok_sh & ~ok_l).then(pl.lit("shares"))
        .when(is_star).then(pl.lit("shares_fallback"))
        .otherwise(pl.lit("lots")).alias("_unit")
    )


def main() -> None:
    t0 = time.time()
    data_dir = Path(settings.data_dir).resolve()
    base = data_dir / "kline_daily"
    files = sorted(base.glob("date=*/part.parquet"))
    if not files:
        raise SystemExit("未找到 kline_daily 分区")

    bak = data_dir / f"backup_volume_fix_{time.strftime('%Y%m%d_%H%M%S')}"
    bak.mkdir(parents=True, exist_ok=False)
    for p in files:
        dst = bak / p.parent.name
        dst.mkdir(parents=True, exist_ok=True)
        shutil.copy2(p, dst / "part.parquet")
    print(f"已备份 {len(files)} 个分区到 {bak}（{time.time()-t0:.1f}s）", flush=True)

    converted_rows = 0
    for p in files:
        df = pl.read_parquet(p)
        df_c = df.with_columns(_classify_expr())
        to_div = (pl.col("_unit") == "shares") | (pl.col("_unit") == "shares_fallback")
        cnt = df_c.filter(to_div).height
        if cnt:
            df_out = df_c.with_columns(
                pl.when(to_div).then(pl.col("volume") / 100.0).otherwise(pl.col("volume")).alias("volume")
            ).select(["symbol", "date", "open", "high", "low", "close", "volume", "amount"])
            tmp = p.with_name("part.parquet.tmp")
            df_out.write_parquet(tmp)
            os.replace(tmp, p)
            converted_rows += cnt
        elif set(df.columns) != {"symbol", "date", "open", "high", "low", "close", "volume", "amount"}:
            tmp = p.with_name("part.parquet.tmp")
            df.select(["symbol", "date", "open", "high", "low", "close", "volume", "amount"]).write_parquet(tmp)
            os.replace(tmp, p)
    print(f"已转换股→手的行数: {converted_rows}，耗时 {time.time()-t0:.1f}s，开始全量回读校验...", flush=True)

    lf = pl.scan_parquet((base / "**" / "*.parquet").as_posix(), extra_columns="ignore").with_columns(_classify_expr())
    remaining = lf.filter(pl.col("_unit") == "shares").select(pl.len()).collect().item()
    print(f"修复后仍判定为股(非兜底)的剩余行数: {remaining}", flush=True)
    assert remaining == 0, f"仍有 {remaining} 行未归一为手！可从 {bak} 回滚"

    print("开始全量重算 enriched...", flush=True)
    enr_rows = run_pipeline(data_dir=data_dir)
    enr_lf = pl.scan_parquet((data_dir / "kline_daily_enriched" / "**" / "*.parquet").as_posix(), extra_columns="ignore")
    tr_max = enr_lf.select(pl.col("turnover_rate").max()).collect().item()
    latest_d = enr_lf.select(pl.col("date").max()).collect().item()
    latest_s = (
        enr_lf.filter(pl.col("date") == latest_d)
        .select(pl.col("turnover_rate").mean().alias("mean"), pl.col("turnover_rate").median().alias("median"), pl.col("turnover_rate").max().alias("max"))
        .collect().to_dicts()[0]
    )
    print(f"enriched 重算完成 {enr_rows} 行（{time.time()-t0:.1f}s）: 全历史 turnover_rate max={tr_max}, 最新日({latest_d}) mean/median/max={latest_s}", flush=True)
    assert tr_max is not None and tr_max <= 100.5, f"T+1 换手率数学上界仍被突破: max={tr_max}"

    summary = {
        "converted_rows": converted_rows,
        "enriched_rows": enr_rows,
        "turnover_max_all_history": tr_max,
        "latest_turnover_stats": latest_s,
        "backup_dir": str(bak),
    }
    (bak / "repair_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print("修复完成:", json.dumps(summary, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""A 股本地数据一次性清洗与全量重建脚本（staging 落盘校验 → 带自动回滚的原子替换）。

流程:
  1. 校验后端 3018 未在运行，创建带时间戳的 backup 目录；
  2. 用 cnhttp（腾讯不复权日K + 东财分红送配）拉取纯 A 股全量日K并写入 staging；
  3. 回读 staging Parquet 校验标的纯度、最新交易日标的数与已知基准价，全过才替换；
  4. 计算窗口内全量除权因子（同源不复权 t < ex_date 前收盘）并写入 staging；
  5. 原子替换线上 kline_daily / adj_factor / instruments，异常时按逆序自动回滚已移动目录；
  6. 全量重算 A 股 enriched 并用腾讯官方 qfq 基准值交叉验证复权正确性；
  7. 重建指数日K（走 cnhttp）与 Crypto 日K/enriched（币安），更新偏好为 cnhttp 主源并清理污染矩阵缓存。
"""
from __future__ import annotations

import json
import logging
import os
import shutil
import socket
import sys
import time
from datetime import date, datetime, timedelta
from datetime import time as dt_time
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "backend"))

from app.config import settings  # noqa: E402
from app.indicators.pipeline import run_pipeline  # noqa: E402
from app.jobs.daily_pipeline import run_market_sync  # noqa: E402
from app.market_time import cn_now, cn_today  # noqa: E402
from app.markets import cn_a_share_expr, is_cn_a_share_symbol  # noqa: E402
from app.plugins.cnhttp.provider import CnHttpProvider, compute_adj_factors_from_bars  # noqa: E402
from app.services import index_sync, preferences  # noqa: E402
from app.services.instrument_sync import _flatten_instruments  # noqa: E402
from app.tickflow.repository import DataStore, KlineRepository  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("rebuild_cn_data")


def _assert_backend_stopped() -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(1.0)
        if s.connect_ex(("127.0.0.1", 3018)) == 0:
            raise SystemExit("后端 3018 端口正在监听，请先执行 scripts/kqctl.sh stop 再运行数据重建")


def _wait_for_post_close_today() -> None:
    now = cn_now()
    target = datetime.combine(now.date(), dt_time(15, 3, 30), tzinfo=now.tzinfo)
    if now.weekday() < 5 and now < target and now.time() >= dt_time(14, 55):
        wait_s = (target - now).total_seconds()
        logger.info("等待收盘数据定型 %.0f 秒...", wait_s)
        time.sleep(wait_s)


def _write_partitions_direct(df: pl.DataFrame, base: Path) -> int:
    base.mkdir(parents=True, exist_ok=True)
    written = 0
    for part in df.partition_by("date", maintain_order=False):
        d = part["date"][0]
        ds = d.isoformat() if hasattr(d, "isoformat") else str(d)
        out_dir = base / f"date={ds}"
        out_dir.mkdir(parents=True, exist_ok=True)
        out = out_dir / "part.parquet"
        tmp = out.with_name("part.parquet.tmp")
        part.sort("symbol").write_parquet(tmp)
        os.replace(tmp, out)
        written += 1
    return written


def _swap_with_rollback(moves: list[tuple[Path, Path]]) -> None:
    """把 [(src, dst)] 依次移动到目标位置；任何一步失败按逆序回滚已完成移动。"""
    done_moves: list[tuple[Path, Path]] = []
    try:
        for src, dst in moves:
            assert src.exists(), f"待替换源不存在，中止: {src}"
            if dst.exists():
                raise RuntimeError(f"目标位置已存在，拒绝覆盖: {dst}")
            shutil.move(str(src), str(dst))
            done_moves.append((src, dst))
    except Exception:
        logger.exception("目录替换发生异常，开始逆序回滚...")
        for src, dst in reversed(done_moves):
            if dst.exists():
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.move(str(dst), str(src))
        raise


def main() -> None:
    os.environ["TZ"] = "Asia/Shanghai"
    if hasattr(time, "tzset"):
        time.tzset()
    _assert_backend_stopped()
    _wait_for_post_close_today()

    t_script = time.time()
    data_dir = Path(settings.data_dir).resolve()
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_dir = data_dir / f"backup_pre_rebuild_{ts}"
    staging_root = data_dir / "_rebuild_staging"
    assert staging_root.parent == data_dir and staging_root.name == "_rebuild_staging"
    backup_dir.mkdir(parents=True, exist_ok=True)
    if staging_root.exists():
        shutil.rmtree(staging_root)
    staging_root.mkdir(parents=True)

    logger.info("数据目录: %s；备份目录: %s", data_dir, backup_dir)

    # 先备份小文件副本（大目录在替换时才 move 进 backup，保留完整回滚副本）
    src_inst = data_dir / "instruments" / "instruments.parquet"
    old_inst_df = pl.read_parquet(src_inst) if src_inst.exists() else pl.DataFrame()
    for small in ["user_data/preferences.json"]:
        src = data_dir / small
        if src.exists():
            dst = backup_dir / small
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)

    provider = CnHttpProvider(max_workers=8)
    try:
        # 1. 纯 A 股维表（真实股本与涨跌停价）+ 保留 crypto 维表
        logger.info("Step 1: 拉取腾讯维表...")
        inst_items = provider.get_instruments("stock")
        assert len(inst_items) >= 5000, f"维表标的过少: {len(inst_items)}"
        assert all(is_cn_a_share_symbol(r["symbol"]) for r in inst_items), "维表混入非 A 股代码"
        inst_cn = pl.DataFrame(_flatten_instruments(inst_items)).with_columns(
            pl.lit(cn_today(), dtype=pl.Date).alias("as_of")
        )
        inst_all = inst_cn
        if not old_inst_df.is_empty() and "market" in old_inst_df.columns:
            cr = old_inst_df.filter(pl.col("market") == "crypto").drop("as_of", strict=False)
            if not cr.is_empty():
                cr = cr.with_columns(pl.lit(cn_today(), dtype=pl.Date).alias("as_of"))
                inst_all = pl.concat([inst_cn, cr.select(inst_cn.columns)], how="diagonal_relaxed")
        inst_out = staging_root / "instruments"
        inst_out.mkdir(parents=True, exist_ok=True)
        inst_all.write_parquet(inst_out / "instruments.parquet")
        symbols = sorted(inst_cn["symbol"].to_list())
        logger.info("维表就绪: A股 %d 只, 合并后总计 %d 行", len(symbols), inst_all.height)

        # 2. 全量日K拉取并【立即写入 staging 分区文件】
        adj_start_date = date(2021, 6, 1)
        bars_start_date = adj_start_date - timedelta(days=45)
        today = cn_today()
        batch_size = 200
        chunks: list[pl.DataFrame] = []
        all_failed: list[str] = []
        t0 = time.time()
        for i in range(0, len(symbols), batch_size):
            b_syms = symbols[i:i + batch_size]
            df_b = provider.get_daily(
                b_syms,
                start_time=datetime.combine(bars_start_date, dt_time.min),
                end_time=datetime.combine(today, dt_time(23, 59)),
            )
            if not df_b.is_empty():
                chunks.append(df_b)
            all_failed.extend(provider.last_failed_symbols)
            if (i // batch_size) % 4 == 0 or i + batch_size >= len(symbols):
                logger.info(
                    "日K进度 %d/%d 标的，累计 %.0f 秒，最近批失败 %d",
                    min(i + batch_size, len(symbols)), len(symbols), time.time() - t0,
                    len(provider.last_failed_symbols),
                )
        if not chunks:
            raise RuntimeError("全量日K拉取为空，中止")
        df_all = pl.concat(chunks, how="diagonal_relaxed").unique(
            subset=["symbol", "date"], keep="last"
        ).sort(["symbol", "date"])
        del chunks

        staging_daily = staging_root / "kline_daily"
        n_parts = _write_partitions_direct(df_all, staging_daily)
        logger.info("staging 日K已落盘分区文件: %d 个分区, 耗时 %.0fs", n_parts, time.time() - t0)
        assert n_parts >= 1000, f"staging 落盘分区数异常: {n_parts}"

        # 3. 回读 staging Parquet 严格校验（线上目录此时尚未做任何修改）
        lf = pl.scan_parquet((staging_daily / "**" / "*.parquet").as_posix())
        stats = lf.select(
            pl.len().alias("rows"),
            pl.col("symbol").n_unique().alias("n_syms"),
            pl.col("date").min().alias("min_d"),
            pl.col("date").max().alias("max_d"),
        ).collect().to_dicts()[0]
        non_a = lf.filter(~cn_a_share_expr("symbol")).select(pl.len()).collect().item()
        max_d_cnt = lf.filter(pl.col("date") == stats["max_d"]).select(pl.len()).collect().item()
        spot = lf.filter(
            (pl.col("symbol") == "600000.SH") & (pl.col("date") == date(2026, 12, 21))
        ).select("close").collect()["close"].to_list()
        logger.info("staging 回读校验: %s, non_a=%d, 最新日标的=%d, 600000 12-21=%s",
                    stats, non_a, max_d_cnt, spot)
        assert non_a == 0 and stats["n_syms"] >= 5000 and max_d_cnt >= 4500, "staging 纯度或覆盖校验未通过"
        assert stats["min_d"] <= bars_start_date + timedelta(days=10), f"起点日期异常: {stats['min_d']}"
        assert spot and abs(spot[0] - 10.50) < 1e-6, f"600000.SH 2026-12-21 基准价校验失败: {spot}"

        # 4. 全量除权因子（读取 staging 本地不复权日K，同源严格 t < ex_date）
        logger.info("Step 4: 计算全量除权因子...")
        events = [
            ev for ev in provider._fetch_bonus_events(adj_start_date, today)
            if ev["symbol"] in set(symbols)
        ]
        bars_slim = pl.scan_parquet((staging_daily / "**" / "*.parquet").as_posix()).select(
            "symbol", "date", "close"
        ).collect()
        adj_df = compute_adj_factors_from_bars(events, bars_slim)
        del bars_slim
        adj_syms = adj_df["symbol"].n_unique() if adj_df.height else 0
        logger.info("除权因子: 窗口事件 %d → %d 条, 覆盖 %d 只", len(events), adj_df.height, adj_syms)
        assert adj_df.height >= 15000 and adj_syms >= 2000, "除权因子覆盖异常偏低"

        adj_staging_dir = staging_root / "adj_factor"
        adj_staging_dir.mkdir(parents=True, exist_ok=True)
        adj_df.write_parquet(adj_staging_dir / "all.parquet")

        # 5. 全部 staging 产物落盘并校验通过后，旧目录移入 backup、新目录移入线上（带回滚）
        logger.info("Step 5: 原子替换线上 kline_daily / adj_factor，旧 enriched 移入备份待全量重算...")
        swap_moves: list[tuple[Path, Path]] = []
        for name in ("kline_daily", "adj_factor", "kline_daily_enriched"):
            live = data_dir / name
            if live.exists():
                swap_moves.append((live, backup_dir / name))
        swap_moves.extend([
            (staging_root / "kline_daily", data_dir / "kline_daily"),
            (staging_root / "adj_factor", data_dir / "adj_factor"),
        ])
        _swap_with_rollback(swap_moves)

        # 备份新 A 股维表并写入线上维表（保留 crypto 行）
        if src_inst.exists():
            shutil.copy2(src_inst, backup_dir / "instruments_replaced_backup.parquet")
        tmp_inst = data_dir / "instruments" / "instruments.parquet.tmp"
        inst_all.write_parquet(tmp_inst)
        os.replace(tmp_inst, src_inst)

        # 清理污染矩阵磁盘缓存与孤儿 axes 索引（派生缓存，回测按需重建）
        for mdir_name in (".backtest_matrix_cache_cn", ".backtest_matrix_cache_crypto"):
            mdir = data_dir / mdir_name
            if mdir.exists():
                for item in mdir.iterdir():
                    if item.is_dir():
                        shutil.rmtree(item, ignore_errors=True)
                    else:
                        item.unlink(missing_ok=True)

        preferences.save({
            "daily_data_provider": "cnhttp",
            "adj_factor_provider": "same_as_daily",
            "realtime_data_provider": "cnhttp",
        })

        # 6. 全量重算 A 股 enriched 并独立交叉验证复权结果
        logger.info("Step 6: 全量重算 A 股 enriched...")
        t_enr = time.time()
        enr_rows = run_pipeline(data_dir=data_dir)
        logger.info("A 股 enriched 完成: %d 行, 耗时 %.1fs", enr_rows, time.time() - t_enr)
        enr_max = enr_rows and len(list((data_dir / "kline_daily_enriched").glob("date=*")))

        e_file = data_dir / "kline_daily_enriched" / "date=2026-07-15" / "part.parquet"
        e_df = pl.read_parquet(e_file)
        qfq_600000 = e_df.filter(pl.col("symbol") == "600000.SH")["close"].to_list()
        raw_600000 = e_df.filter(pl.col("symbol") == "600000.SH")["raw_close"].to_list()
        logger.info("复权交叉验证 600000.SH 2026-07-15: enriched close=%s, raw_close=%s (基准 qfq 8.89 / raw 9.31)",
                    qfq_600000, raw_600000)
        assert qfq_600000 and abs(qfq_600000[0] - 8.89) < 0.005, f"前复权链交叉验证失败: {qfq_600000}"
        assert raw_600000 and abs(raw_600000[0] - 9.31) < 1e-6, f"raw_close 基准失败: {raw_600000}"

        # 7. 指数日K重建（旧目录移入 backup，失败可恢复，走 cnhttp custom 路由）
        logger.info("Step 7: 重建 A 股指数日K...")
        for d in ("kline_index_daily", "kline_index_enriched"):
            live = data_dir / d
            if live.exists():
                shutil.move(str(live), str(backup_dir / d))
        try:
            from app.tickflow.policy import detect_capabilities
            capset = detect_capabilities(force=True)
            repo = KlineRepository(DataStore(data_dir))
            idx_rows = index_sync.sync_and_persist_index_daily(
                repo, capset,
                start_date=datetime.combine(bars_start_date, dt_time.min),
                end_date=datetime.combine(today, dt_time(23, 59)),
            )
        except Exception:
            logger.exception("指数日K重建失败，恢复原指数目录")
            for d in ("kline_index_daily", "kline_index_enriched"):
                bpath = backup_dir / d
                if bpath.exists() and not (data_dir / d).exists():
                    shutil.move(str(bpath), str(data_dir / d))
            raise
        logger.info("指数日K重建完成: %d 行", idx_rows)

        # 8. Crypto 追平（币安独立源，近 100 天覆盖 9-21 至今缺口）
        logger.info("Step 8: 同步 Crypto 日K与 enriched...")
        cr_res = run_market_sync("crypto", repo, count_days=100)
        logger.info("Crypto 同步结果: %s", cr_res)
        repo.rebuild_views()

        if staging_root.exists():
            shutil.rmtree(staging_root, ignore_errors=True)

        summary = {
            "finished_at": datetime.now().isoformat(),
            "total_elapsed_s": round(time.time() - t_script, 1),
            "a_share_instruments": int(inst_cn.height),
            "a_daily_rows": int(stats["rows"]),
            "a_daily_min_date": str(stats["min_d"]),
            "a_daily_max_date": str(stats["max_d"]),
            "a_daily_partitions": int(n_parts),
            "adj_factor_rows": int(adj_df.height),
            "adj_factor_symbols": int(adj_syms),
            "enriched_rows": int(enr_rows),
            "enriched_partitions": enr_max,
            "index_daily_rows": int(idx_rows),
            "crypto": cr_res,
            "backup_dir": str(backup_dir),
        }
        (backup_dir / "rebuild_summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        logger.info("全部完成！摘要: %s", json.dumps(summary, ensure_ascii=False))
    finally:
        provider.close()


if __name__ == "__main__":
    main()

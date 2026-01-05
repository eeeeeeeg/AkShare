#!/usr/bin/env python
"""
Fetch A-share minute bars via AkShare and store each symbol to a parquet file.
Incremental update: read the latest timestamp from existing parquet, fetch new
data up to the chosen end time, merge, and rewrite only when new rows exist.
Intended to be run once per day by a scheduler (cron/Task Scheduler).
"""

from __future__ import annotations

import argparse
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path
from typing import Iterable, List, Optional, Tuple

import akshare as ak
import pandas as pd

TIME_COL_CANDIDATES = [
    "\u65f6\u95f4",  # 时间
    "\u65e5\u671f",  # 日期
    "\u4ea4\u6613\u65f6\u95f4",  # 交易时间
    "timestamp",
    "datetime",
]
CODE_COL_CANDIDATES = [
    "\u4ee3\u7801",  # 代码
    "\u80a1\u7968\u4ee3\u7801",  # 股票代码
    "\u8bc1\u5238\u4ee3\u7801",  # 证券代码
    "symbol",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Download all A-share minute data to parquet files (incremental).")
    parser.add_argument("--out-dir", default="data/minute", type=Path, help="Directory to save parquet files.")
    parser.add_argument("--log-dir", default="logs", type=Path, help="Directory to save log files.")
    parser.add_argument(
        "--start-date",
        default=None,
        help="Start datetime (YYYY-MM-DD HH:MM:SS). Used only when parquet not found; otherwise derived from last row.",
    )
    parser.add_argument(
        "--end-date",
        default=None,
        help="End datetime (YYYY-MM-DD HH:MM:SS). Default: today 15:00:00.",
    )
    parser.add_argument(
        "--period",
        choices=["1", "5", "15", "30", "60"],
        default="1",
        help="Minute period: 1, 5, 15, 30, or 60.",
    )
    parser.add_argument(
        "--adjust",
        choices=["", "qfq", "hfq"],
        default="qfq",
        help='Adjustment type: "" (none), "qfq", or "hfq".',
    )
    parser.add_argument("--workers", type=int, default=4, help="Concurrent workers for downloads.")
    parser.add_argument("--debug", action="store_true", help="Enable debug logging for fetched frames.")
    return parser.parse_args()


def setup_logging(log_dir: Path, debug: bool = False) -> None:
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"download_minute_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
    log_level = logging.DEBUG if debug else logging.INFO
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")

    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setLevel(log_level)
    file_handler.setFormatter(formatter)

    console_handler = logging.StreamHandler()
    console_handler.setLevel(log_level)
    console_handler.setFormatter(formatter)

    root = logging.getLogger()
    root.setLevel(log_level)
    root.handlers = []
    root.addHandler(file_handler)
    root.addHandler(console_handler)

    logging.info("Log file: %s", log_file)


def load_symbols() -> List[str]:
    spot = ak.stock_zh_a_spot_em()
    if spot is None or spot.empty:
        raise RuntimeError("Failed to load symbol list from AkShare.")

    col = next((c for c in CODE_COL_CANDIDATES if c in spot.columns), None)
    if col is None:
        raise RuntimeError(f"Symbol column not found, columns={spot.columns.tolist()}")
    return spot[col].dropna().astype(str).str.strip().tolist()


def get_default_date_range() -> tuple[str, str]:
    end = datetime.now().replace(hour=15, minute=0, second=0, microsecond=0)
    start = (end - timedelta(days=30)).replace(hour=9, minute=30, second=0, microsecond=0)
    return start.strftime("%Y-%m-%d %H:%M:%S"), end.strftime("%Y-%m-%d %H:%M:%S")


def detect_time_col(df: pd.DataFrame) -> str:
    col = next((c for c in TIME_COL_CANDIDATES if c in df.columns), None)
    if col is None:
        raise RuntimeError(f"Time column not found, columns={df.columns.tolist()}")
    return col


def fetch_symbol(
    symbol: str,
    period: str,
    start_date: str,
    end_date: str,
    adjust: str,
    debug: bool = False,
) -> Tuple[pd.DataFrame, str]:
    df = ak.stock_zh_a_hist_min_em(
        symbol=symbol,
        period=period,
        adjust=adjust,
        start_date=start_date,
        end_date=end_date,
    )
    if df is None or df.empty:
        raise RuntimeError(f"No data for symbol {symbol}")

    if debug:
        logging.debug("Fetched %s rows for %s, columns=%s", len(df), symbol, df.columns.tolist())

    df = df.copy()
    time_col = detect_time_col(df)
    df[time_col] = pd.to_datetime(df[time_col], errors="coerce")
    df = df.dropna(subset=[time_col]).sort_values(time_col)
    return df, time_col


def read_existing(path: Path) -> Tuple[pd.DataFrame, str, Optional[pd.Timestamp]]:
    df = pd.read_parquet(path)
    time_col = detect_time_col(df)
    df[time_col] = pd.to_datetime(df[time_col], errors="coerce")
    df = df.dropna(subset=[time_col]).sort_values(time_col)
    last_ts = df[time_col].max() if not df.empty else None
    return df, time_col, last_ts


def merge_frames(
    existing_df: Optional[pd.DataFrame],
    new_df: pd.DataFrame,
    existing_time_col: Optional[str],
    new_time_col: str,
) -> Tuple[pd.DataFrame, bool, str]:
    """
    Merge existing and new data, drop duplicates by time column.
    Returns (merged_df, has_new_rows, time_col_used).
    """
    time_col = existing_time_col or new_time_col

    if existing_time_col and new_time_col != existing_time_col:
        new_df = new_df.rename(columns={new_time_col: time_col})
    if existing_df is None or existing_df.empty:
        merged = new_df
    else:
        merged = pd.concat([existing_df, new_df], ignore_index=True)
    merged = merged.dropna(subset=[time_col]).drop_duplicates(subset=[time_col], keep="last").sort_values(time_col)

    has_new = existing_df is None or len(merged) > len(existing_df)
    return merged, has_new, time_col


def download_all(
    symbols: Iterable[str],
    period: str,
    base_start: str,
    base_end: str,
    adjust: str,
    out_dir: Path,
    workers: int,
    debug: bool = False,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)

    def worker(sym: str) -> tuple[str, bool, str]:
        path = out_dir / f"{sym}.parquet"
        existing_df: Optional[pd.DataFrame] = None
        existing_time_col: Optional[str] = None
        last_ts: Optional[pd.Timestamp] = None

        if path.exists():
            try:
                existing_df, existing_time_col, last_ts = read_existing(path)
            except Exception as exc:  # noqa: BLE001
                return sym, False, f"read existing failed: {exc}"

        start_for_fetch = base_start
        if last_ts is not None:
            # Fetch from last timestamp to ensure no gaps; duplicates get dropped.
            start_for_fetch = last_ts.strftime("%Y-%m-%d %H:%M:%S")

        try:
            start_dt = pd.to_datetime(start_for_fetch)
            end_dt = pd.to_datetime(base_end)
        except Exception as exc:  # noqa: BLE001
            return sym, False, f"invalid datetime: {exc}"

        if start_dt >= end_dt:
            return sym, True, "up-to-date"

        try:
            new_df, new_time_col = fetch_symbol(sym, period, start_for_fetch, base_end, adjust, debug)
        except Exception as exc:  # noqa: BLE001
            return sym, False, str(exc)

        merged, has_new, time_col = merge_frames(existing_df, new_df, existing_time_col, new_time_col)
        if not has_new:
            return sym, True, "no new rows"

        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            merged.to_parquet(path, index=False, engine="pyarrow")
        except Exception as exc:  # noqa: BLE001
            return sym, False, f"write failed: {exc}"

        return sym, True, f"updated {len(merged)} rows, last={merged[time_col].max()}"

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {executor.submit(worker, sym): sym for sym in symbols}
        for fut in as_completed(futures):
            sym = futures[fut]
            ok = False
            msg = ""
            try:
                sym, ok, msg = fut.result()
            except Exception as exc:  # noqa: BLE001
                msg = str(exc)
            if ok:
                logging.info("Done %s: %s", sym, msg)
            else:
                logging.warning("Failed %s: %s", sym, msg)


def run_once(args: argparse.Namespace) -> None:
    default_start, default_end = get_default_date_range()
    base_start = args.start_date or default_start
    base_end = args.end_date or default_end

    logging.info("Period: %s minute(s)", args.period)
    logging.info("Date range: %s to %s", base_start, base_end)
    logging.info("Adjust: %s", args.adjust)

    symbols = load_symbols()
    logging.info("Loaded %d symbols", len(symbols))

    download_all(
        symbols=symbols,
        period=args.period,
        base_start=base_start,
        base_end=base_end,
        adjust=args.adjust,
        out_dir=args.out_dir,
        workers=args.workers,
        debug=args.debug,
    )


def main() -> None:
    args = parse_args()
    setup_logging(args.log_dir, args.debug)
    run_once(args)


if __name__ == "__main__":
    main()

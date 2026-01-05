#!/usr/bin/env python
"""
Simple daily scheduler: run fetch_daily_parquet.py once per day at a fixed time.
Use Windows Task Scheduler or keep this process running in a service/PM.
"""

from __future__ import annotations

import argparse
import logging
import shlex
import subprocess
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path


def seconds_until(hour: int, minute: int) -> float:
    now = datetime.now()
    target = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if target <= now:
        target += timedelta(days=1)
    return (target - now).total_seconds()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run fetch_daily_parquet once per day at a fixed time.")
    parser.add_argument("--hour", type=int, default=16, help="Hour of day to run (24h, default 16).")
    parser.add_argument("--minute", type=int, default=0, help="Minute of hour to run (default 0).")
    parser.add_argument(
        "--fetch-cmd",
        default="python fetch_daily_parquet.py",
        help="Command to execute for the data job; pass flags here, e.g. \"python fetch_daily_parquet.py --period 1\"",
    )
    parser.add_argument("--workdir", type=Path, default=Path("."), help="Working directory for the command.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    while True:
        wait_seconds = seconds_until(args.hour, args.minute)
        logging.info("Sleeping %.0f seconds until %02d:%02d", wait_seconds, args.hour, args.minute)
        time.sleep(wait_seconds)

        cmd_list = shlex.split(args.fetch_cmd)
        logging.info("Starting job: %s", " ".join(cmd_list))
        try:
            result = subprocess.run(cmd_list, cwd=args.workdir, check=False)
            logging.info("Job finished with return code %s", result.returncode)
        except Exception as exc:  # noqa: BLE001
            logging.exception("Job failed: %s", exc)


if __name__ == "__main__":
    main()

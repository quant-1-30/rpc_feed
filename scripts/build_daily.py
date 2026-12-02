#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import sys
import glob
import time
import argparse
from pathlib import Path
from dotenv import load_dotenv
import duckdb

_REPO_ROOT = str(Path(__file__).resolve().parent.parent)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from rpc_feed.utils.io import build_daily_quarter
from rpc_feed.utils.wrapper import env_int


def build_all(dataset_root: Path, types=("benchmark", "fund", "stock"), force: bool = False) -> int:
    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone='UTC';")
    con.execute(f"SET threads={env_int('BACKFILL_THREADS', 4)};")
    con.execute("SET preserve_insertion_order=false;")

    t0 = time.time()
    total_months = 0
    try:
        for t in types:
            type_root = dataset_root / t
            if not type_root.exists():
                continue
            for yd in sorted(glob.glob(f"{type_root}/year=*")):
                y = yd.split("year=")[1]
                y_months = sum(
                    build_daily_quarter(con, type_root, y, qd.split("quarter=")[1], force=force)
                    for qd in sorted(glob.glob(f"{yd}/quarter=*"))
                )
                total_months += y_months
                print(
                    f"[{time.strftime('%H:%M:%S')}] {t}/{y}: update {y_months} parquets "
                    f"(total {total_months}, elapsed {time.time() - t0:.1f}s)",
                    flush=True,
                )
    finally:
        con.close()
    print(f"Done: update {total_months} daily parquets, elapsed {(time.time() - t0) / 60:.1f} minutes")
    return total_months


if __name__ == "__main__":
    """
        {DUCKDATASET}/daily/{benchmark,fund,stock}/year=YYYY/quarter=Q#/date=YYYYMM/part-0.parquet

        poetry run python scripts/build_daily.py                  # increment for missing mtime
        poetry run python scripts/build_daily.py --force          # force 
        poetry run python scripts/build_daily.py --types stock fund
    """

    load_dotenv()
    parser = argparse.ArgumentParser(description="Build daily parquet lake from minute parquet lake")
    parser.add_argument("--root", default=os.getenv("DUCKDATASET", "~/Downloads/quant/parquet"))
    parser.add_argument("--types", nargs="+", default=["benchmark", "fund", "stock"])
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    build_all(Path(args.root).expanduser().resolve(), types=args.types, force=args.force)

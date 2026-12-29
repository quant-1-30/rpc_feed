#!/usr/bin/env python3
# -*- coding: utf-8 -*-


from __future__ import annotations

import argparse
import os
import re
import shutil
from pathlib import Path
from typing import Dict, List, Tuple
from urllib.parse import unquote

import numpy as np
import pyarrow.parquet as pq
from dotenv import load_dotenv

DUP_SID_RE = re.compile(r"^[0-9A-Za-z]{6}(?:\(\d+\))$")


def _base_code(sid: str) -> str:
    return sid.split("(", 1)[0]


def _decode(raw: str) -> str:
    return unquote(raw)


def _n_rows(part: Path) -> int:
    try:
        return pq.read_metadata(str(part)).num_rows
    except Exception:
        return 0


def _load_daily_closes(sid_dir: Path) -> Dict[int, int]:
    """{day_int: last_close} aggregated across every date= month (resolution-agnostic)."""
    out: Dict[int, int] = {}
    for sub in sid_dir.iterdir():
        if not sub.is_dir() or not sub.name.startswith("date="):
            continue
        part = sub / "part-0.parquet"
        if not part.exists():
            continue
        try:
            t = pq.ParquetFile(str(part)).read(columns=["datetime", "close"])
            days = t["datetime"].to_numpy().astype("datetime64[D]").astype("int64")
            closes = t["close"].to_numpy()
            for i in range(len(days)):
                out[int(days[i])] = int(closes[i])
        except Exception:
            continue
    return out


def compare_dup_with_clean(dup_dir: Path, clean_dir: Path, min_match_rate: float, ret_tol: float) -> Tuple[str, dict]:
    """Compare a '(n)' dir against its clean base-code sibling on day-aligned daily returns."""
    ddup = _load_daily_closes(dup_dir)
    dclean = _load_daily_closes(clean_dir)
    common = sorted(set(ddup) & set(dclean))

    if len(common) < 5:
        return "differs", {"reason": f"too few common days ({len(common)})"}

    # Never delete a superset: if the dup carries days the clean code lacks, it is NOT redundant.
    if len(ddup) > len(dclean):
        return "differs", {"reason": f"dup has {len(ddup)} days > clean {len(dclean)} (superset, review)"}

    matched = 0
    compared = 0
    for i in range(len(common) - 1):
        d0, d1 = common[i], common[i + 1]
        p0d, p0c = ddup[d0], dclean[d0]
        if p0d <= 0 or p0c <= 0:
            continue
        rd = ddup[d1] / p0d - 1.0
        rc = dclean[d1] / p0c - 1.0
        compared += 1
        if abs(rd - rc) <= ret_tol:
            matched += 1

    rate = matched / compared if compared else 0.0
    if rate < min_match_rate:
        return "differs", {"reason": f"daily-return match {rate:.2%} < {min_match_rate:.0%} ({matched}/{compared})"}
    return "identical", {"common_days": len(common), "return_match_rate": round(rate, 4), "n_ret": compared}


def scan_duplicates(root: Path, types: Tuple[str, ...], min_match_rate: float, ret_tol: float) -> Dict[str, Dict[str, List[dict]]]:
    """Return {type: {"identical": [...], "differs": [...], "orphan": [...]}}."""
    result: Dict[str, Dict[str, List[dict]]] = {}
    for t in types:
        t_root = root / t
        if not t_root.exists():
            continue
        buckets: Dict[str, List[dict]] = {"identical": [], "differs": [], "orphan": []}
        for q_dir in sorted(t_root.glob("year=*/quarter=*")):
            sid_dirs = sorted(d for d in q_dir.iterdir() if d.is_dir() and d.name.startswith("sid="))
            clean_set = {_decode(d.name.split("=", 1)[1]) for d in sid_dirs}
            for d in sid_dirs:
                raw = d.name.split("=", 1)[1]
                dec = _decode(raw)
                if not DUP_SID_RE.match(dec):
                    continue
                base = _base_code(dec)
                rows = sum(_n_rows(sub / "part-0.parquet") for sub in d.iterdir()
                           if sub.is_dir() and sub.name.startswith("date="))
                entry = {
                    "quarter": f"{q_dir.parent.name}/{q_dir.name}", "base": base, "dup": dec,
                    "dup_dir": str(d), "rows": rows,
                }
                if base not in clean_set:
                    entry["reason"] = "no clean sibling"
                    buckets["orphan"].append(entry)
                    continue
                verdict, details = compare_dup_with_clean(d, q_dir / f"sid={base}", min_match_rate, ret_tol)
                entry["details"] = details
                buckets[verdict].append(entry)
        result[t] = buckets
    return result


def main() -> None:
    load_dotenv()
    ap = argparse.ArgumentParser(description="Deduplicate '(n)'-suffixed duplicate-code sid dirs in the tick/minute lake")
    ap.add_argument("--root", default=os.getenv("DUCKDATASET", "~/Downloads/quant/parquet"))
    ap.add_argument("--types", nargs="+", default=["stock", "fund"])
    ap.add_argument("--min-match-rate", type=float, default=0.90,
                    help="Daily-return match rate required for 'identical' (default 0.90)")
    ap.add_argument("--ret-tol", type=float, default=0.001,
                    help="Absolute daily-return diff tolerance for a 'match' (default 0.001 = 10bp)")
    ap.add_argument("--apply", action="store_true", help="Delete only 'identical' duplicate sid=* dirs (default: dry-run)")
    args = ap.parse_args()

    root = Path(args.root).expanduser().resolve()
    report = scan_duplicates(root, tuple(args.types), args.min_match_rate, args.ret_tol)

    n_del = n_rows_del = n_diff = n_orph = 0
    for t, buckets in report.items():
        n_id, n_df, n_or = len(buckets["identical"]), len(buckets["differs"]), len(buckets["orphan"])
        print(f"\n[{t}] '(n)' dup dirs: identical={n_id}  differs={n_df}  orphan={n_or}")

        for it in buckets["identical"]:
            n_del += 1
            n_rows_del += it["rows"]
            line = f"  {it['quarter']:>18} | {it['dup']:<12} -> keep {it['base']} | rows={it['rows']:>9,} | {it['details']}"
            if args.apply:
                shutil.rmtree(it["dup_dir"])  # no ignore_errors: failures are loud
                print(f"  DELETED {line}")
            else:
                print(f"  WOULD-DELETE {line}")

        for it in buckets["differs"]:
            n_diff += 1
            print(f"  KEEP(differs) {it['quarter']} {it['dup']} vs {it['base']}: {it['details']}")
        for it in buckets["orphan"]:
            n_orph += 1
            print(f"  KEEP(orphan)  {it['quarter']} {it['dup']}: {it['reason']}")

    print(f"\nSummary: {'deleted' if args.apply else 'would-delete'}={n_del} dirs ({n_rows_del:,} rows) | keep(differs)={n_diff} | keep(orphan)={n_orph}")
    if args.apply:
        print("Deleted only 'identical' duplicates. Now rebuild daily (drop stale daily months first so merge does not keep old dup rows):")
        print("  poetry run python scripts/build_daily.py --force --types stock fund")
    else:
        print("DRY-RUN — nothing deleted. Re-run with --apply to delete 'identical' duplicates only.")


if __name__ == "__main__":
    """Deduplicate re-exported '(n)'-suffixed sid directories in the tick/minute parquet lake.

    Root cause: the SAME security is exported twice — once under its clean 6-char code (``sid=000001``)
    and again under a URL-encoded duplicate-code collision (``sid=000001%281%29`` = ``000001(1)``).
    The duplicate re-export is often DEGRADED: different datetime resolution (``timestamp[us]`` vs
    ``timestamp[ms]``), a 1-minute label offset (09:30 vs 09:31 start), and occasionally missing days.

    '(n)' has TWO distinct meanings and MUST be disambiguated by DATA, not name:
    (a) re-export duplicate (same security, degraded bars)   -> safe to delete (keep clean code)
    (b) code-reuse distinct security (old delisted / graded-fund share vs new listing) -> MUST keep

    SAFETY (no false deletion) — a '(n)' dir is deleted ONLY if ALL hold:
    1. It is a '(n)'-suffixed dir (a clean 6-char dir is NEVER a deletion candidate).
    2. Its clean base-code sibling EXISTS in the same quarter (else 'orphan', kept).
    3. Daily-close-aligned daily-return match rate >= --min-match-rate (default 90%) on common days.
        Aligned by DAY (resolution-agnostic, tolerant of us/ms + 1-min label offset + missing days),
        compared on RETURNS (tolerant of 复权 scaling and 1-tick offsets; distinct securities ~0%).
    4. The dup is NOT a superset (never delete a dup that has MORE days than the clean code).
    Any mismatch => 'differs' (kept, with reason).  Only 'identical' is removed under --apply.

    Usage:
    poetry run python scripts/dedup_sids.py                # dry-run: classify + list, delete nothing
    poetry run python scripts/dedup_sids.py --apply        # delete only 'identical' duplicates
    poetry run python scripts/dedup_sids.py --types stock fund --min-match-rate 0.9 --ret-tol 0.001
    """

    main()

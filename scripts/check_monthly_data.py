#!/usr/bin/env python3

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import statistics
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import unquote

from dotenv import load_dotenv
import pyarrow.parquet as pq

START_YM, END_YM = 200001, 202611
BARS_PER_DAY = 240
VALID_SID_RE = re.compile(r"^[0-9A-Za-z]{6}$")
VALID_BENCH_SID_RE = re.compile(r"^[0-9A-Za-z]{4,6}$")

DUP_SID_RE = re.compile(r"^[0-9A-Za-z]{6}(?:\(\d+\))$") # "(n)" 000001 vs 000001(1) 
ANCHOR_STOCK_SIDS = ("000001", "000002", "600000", "600036", "600519", "601318", "000858", "600030")
ANCHOR_BENCH_SIDS = ("1A0001", "1B0688", "2A01", "399006")


@dataclass
class MonthStat:
    ym: int
    rows: int          # -1 means broken/missing part-0.parquet
    days: int          # unique trading days (or max(rows // 240) for tick)
    sids: int          # unique valid sids (or sampled/quarter sid count for tick)
    bench_days: int = -1
    day_set: Optional[set] = None
    bad_sids: Optional[List[str]] = None
    dup_sids: Optional[List[str]] = None


def _decode_sid(raw: str) -> str:
    """URL-decode a hive-partition sid value ('600146%281%29' -> '600146(1)')."""
    return unquote(raw)


def _base_code(sid: str) -> str:
    """Strip the duplicate '(n)' suffix to the canonical 6-char base code."""
    return sid.split("(", 1)[0]


def _classify_sid(sid: str) -> str:
    """Classify a (decoded) sid as clean / duplicate '(n)' / malformed."""
    if VALID_SID_RE.match(sid):
        return "clean"
    if DUP_SID_RE.match(sid):
        return "duplicate"
    return "malformed"


def expected_months(start_ym: int, end_ym: int) -> List[int]:
    out: List[int] = []
    y, m = divmod(start_ym, 100)
    while y * 100 + m <= end_ym:
        out.append(y * 100 + m)
        m += 1
        if m > 12:
            m, y = 1, y + 1
    return out


def _ym_quarter(ym: int) -> Tuple[int, str]:
    y, m = divmod(ym, 100)
    return y, f"Q{(m - 1) // 3 + 1}"


def scan_daily_type(root: Path, asset_type: str, start_ym: int, end_ym: int) -> Dict[int, MonthStat]:
    """Scan daily/{type}/year=*/quarter=*/date=YYYYMM/part-0.parquet projecting only (day, sid)."""
    out: Dict[int, MonthStat] = {}
    pattern = f"{root}/daily/{asset_type}/year=*/quarter=*/date=*"
    for d in sorted(glob.glob(pattern)):
        base = os.path.basename(d)
        if not base.startswith("date="):
            continue
        try:
            ym = int(base.split("=", 1)[1])
        except ValueError:
            continue
        if ym < start_ym or ym > end_ym:
            continue
        part = os.path.join(d, "part-0.parquet")
        if not os.path.exists(part):
            out[ym] = MonthStat(ym=ym, rows=-1, days=0, sids=0)
            continue
        try:
            pf = pq.ParquetFile(part)
            n_rows = pf.metadata.num_rows
            if n_rows == 0:
                out[ym] = MonthStat(ym=ym, rows=0, days=0, sids=0)
                continue
            names = set(pf.schema_arrow.names)
            cols = [c for c in ("day", "sid") if c in names]
            tbl = pf.read(columns=cols) if cols else None
            d_set = {str(x) for x in tbl["day"].to_pylist()} if tbl is not None and "day" in names else set()
            n_days = len(d_set)
            raw_sids = (
                {s.decode() if isinstance(s, bytes) else str(s) for s in tbl["sid"].to_pylist()}
                if tbl is not None and "sid" in names
                else set()
            )
            if asset_type == "benchmark":
                sid_re = VALID_BENCH_SID_RE
                bad = sorted(s for s in raw_sids if not sid_re.match(s))
                dup: List[str] = []
                n_sids = len(raw_sids) - len(bad)
            else:
                bad = sorted(s for s in raw_sids if _classify_sid(s) == "malformed")
                dup = sorted(s for s in raw_sids if _classify_sid(s) == "duplicate")
                # 去重: 000001 与 000001(1) 是同一证券的重复导出, 计为 1 个 base code
                n_sids = len({_base_code(s) for s in raw_sids if _classify_sid(s) != "malformed"})
            out[ym] = MonthStat(ym=ym, rows=n_rows, days=n_days, sids=n_sids, day_set=d_set,
                                bad_sids=bad, dup_sids=dup)
        except Exception:
            out[ym] = MonthStat(ym=ym, rows=-1, days=0, sids=0)
    return out


def _pick_quarter_sids(q_dir: Path, asset_type: str, sample_k: int) -> Tuple[List[str], List[str]]:
    """List sid=* directories in one quarter; return (full_raw_sids, deterministic sample_sids)."""
    if not q_dir.is_dir():
        return [], []
    all_sids = sorted(
        entry.name.split("=", 1)[1]
        for entry in os.scandir(q_dir)
        if entry.is_dir() and entry.name.startswith("sid=")
    )
    total = len(all_sids)
    if total == 0:
        return [], []
    if asset_type == "benchmark" or total <= sample_k:
        return all_sids, all_sids

    all_set = set(all_sids)
    anchors = ANCHOR_STOCK_SIDS if asset_type == "stock" else ()
    chosen = [s for s in anchors if s in all_set]
    rem = max(0, sample_k - len(chosen))
    if rem > 0:
        step = max(1, total // rem)
        for s in all_sids[::step]:
            if s not in chosen:
                chosen.append(s)
            if len(chosen) >= sample_k:
                break
    return all_sids, chosen


def scan_tick_type(
    root: Path,
    asset_type: str,
    start_ym: int,
    end_ym: int,
    sample_k: int = 20,
    full_sid_count: bool = True,
) -> Dict[int, MonthStat]:
    """Metadata-only scan of 1-min tick lake ({root}/{type}/year=*/quarter=*/sid=*/date=YYYYMM/part-0.parquet).

    Monthly active-sid count is EXACT by default (iterate quarter sid dirs for ``date={ym}`` presence)
    so the sid-drop detection is not polluted by the noisy 20-sample presence-ratio extrapolation.
    """
    out: Dict[int, MonthStat] = {}
    months = expected_months(start_ym, end_ym)
    by_quarter: Dict[Tuple[int, str], List[int]] = {}
    for ym in months:
        by_quarter.setdefault(_ym_quarter(ym), []).append(ym)

    for (y, q), q_yms in sorted(by_quarter.items()):
        q_dir = root / asset_type / f"year={y}" / f"quarter={q}"
        all_raw_sids, sample_sids = _pick_quarter_sids(q_dir, asset_type, sample_k)
        if not sample_sids:
            continue

        exact = bool(full_sid_count) and asset_type != "benchmark"

        for ym in q_yms:
            day_counts: List[int] = []
            row_sum = 0
            broken = 0
            present_sample = 0
            for sid in sample_sids:
                part = q_dir / f"sid={sid}" / f"date={ym}" / "part-0.parquet"
                if not part.exists():
                    continue
                present_sample += 1
                try:
                    nr = pq.read_metadata(part).num_rows
                    row_sum += nr
                    if nr > 0:
                        day_counts.append(nr // BARS_PER_DAY)
                except Exception:
                    broken += 1

            if present_sample == 0:
                continue

            dup: List[str] = []
            malformed: List[str] = []
            if exact:
                present_decoded: List[str] = []
                for s in all_raw_sids:
                    if (q_dir / f"sid={s}" / f"date={ym}" / "part-0.parquet").exists():
                        present_decoded.append(_decode_sid(s))
                # 去重: 000001 与 000001(1) 是同一证券的重复导出, 计为 1 个 base code
                m_sids = len({_base_code(sd) for sd in present_decoded if _classify_sid(sd) != "malformed"})
                for sd in present_decoded:
                    cls = _classify_sid(sd)
                    if cls == "duplicate":
                        dup.append(sd)
                    elif cls == "malformed":
                        malformed.append(sd)
            else:
                m_sids = int(round(len(all_raw_sids) * (present_sample / len(sample_sids))))

            if broken > 0 and not day_counts:
                out[ym] = MonthStat(ym=ym, rows=-1, days=0, sids=m_sids, dup_sids=dup, bad_sids=malformed)
            else:
                # Max across anchor/sampled stocks = market trading days present in this tick month
                # (individual stocks may be suspended, so max filters single-stock halts)
                est_days = max(day_counts) if day_counts else 0
                out[ym] = MonthStat(ym=ym, rows=row_sum, days=est_days, sids=m_sids, dup_sids=dup, bad_sids=malformed)
    return out


def diagnose(
    stats: Dict[int, MonthStat],
    months: List[int],
    bench_days: Dict[int, int],
    bench_day_sets: Optional[Dict[int, set]] = None,
    sid_drop_ratio: float = 0.20,
) -> Dict[str, List]:
    """Classify missing, empty, broken, incomplete-day, and sid-drop months."""
    missing = [ym for ym in months if ym not in stats]
    empty = [ym for ym in months if ym in stats and stats[ym].rows == 0]
    broken = [ym for ym in months if ym in stats and stats[ym].rows < 0]

    incomplete_days: List[Dict] = []
    sid_drops: List[Dict] = []
    bad_sids: List[Dict] = []
    dup_sids: List[Dict] = []

    present = sorted(ym for ym, st in stats.items() if st.rows > 0)
    for idx, ym in enumerate(present):
        st = stats[ym]
        bd = bench_days.get(ym, -1)
        st.bench_days = bd
        if st.bad_sids:
            bad_sids.append({"ym": ym, "count": len(st.bad_sids), "samples": st.bad_sids[:5]})
        if st.dup_sids:
            dup_sids.append({"ym": ym, "count": len(st.dup_sids), "samples": st.dup_sids[:5]})
        if bd > 0 and st.days < bd:
            bset = (bench_day_sets or {}).get(ym)
            miss_dates = sorted(bset - st.day_set) if (bset and st.day_set is not None) else []
            incomplete_days.append({
                "ym": ym, "days": st.days, "bench_days": bd,
                "missing_days": bd - st.days, "sids": st.sids, "missing_dates": miss_dates,
            })

        # Neighboring-month median sid count (skip boundary months without both sides).
        # NOTE: exact monthly counts make this valid; sample-estimate mode must NOT run this check.
        neigh = [stats[present[j]].sids for j in range(max(0, idx - 2), min(len(present), idx + 3)) if j != idx and stats[present[j]].sids > 0]
        if len(neigh) >= 2 and st.sids > 0:
            med = statistics.median(neigh)
            if med >= 50 and st.sids < med * (1.0 - sid_drop_ratio):
                sid_drops.append({"ym": ym, "sids": st.sids, "neighbor_median": int(med), "drop_pct": round((1.0 - st.sids / med) * 100, 1)})

    return {
        "covered": len(stats),
        "expected": len(months),
        "missing": missing,
        "empty": empty,
        "broken": broken,
        "incomplete_days": incomplete_days,
        "sid_drops": sid_drops,
        "bad_sids": bad_sids,
        "dup_sids": dup_sids,
    }


def _print_report(tag: str, diag: Dict[str, List]) -> None:
    print(f"\n[{tag}] Covered months {diag['covered']}/{diag['expected']}")
    for key, label in (("missing", "Completely missing"), ("empty", "Empty (0 rows)"), ("broken", "Broken (read failed)")):
        vals = diag[key]
        if vals:
            preview = f"{vals[:15]} ... (+{len(vals) - 15})" if len(vals) > 15 else str(vals)
            print(f"  ❌ {label} ({len(vals)}): {preview}")
        else:
            print(f"  ✅ {label}: None")

    inc = diag["incomplete_days"]
    if inc:
        print(f"  ⚠️  Incomplete trading days vs benchmark ({len(inc)}):")
        for item in inc:
            md = item.get("missing_dates") or []
            md_str = f" | dates={md[:6]}{'...' if len(md) > 6 else ''}" if md else ""
            print(f"      {item['ym']}: days={item['days']:>2}/{item['bench_days']:<2} (missing {item['missing_days']}d, sids={item['sids']}){md_str}")
    else:
        print("  ✅ Incomplete trading days: None")

    drops = diag["sid_drops"]
    if drops:
        print(f"  ⚠️  Active sid count drop >20% vs neighbors ({len(drops)}):")
        for item in drops:
            print(f"      {item['ym']}: sids={item['sids']} vs neighbor_med={item['neighbor_median']} (-{item['drop_pct']}%)")
    else:
        print("  ✅ Active sid count drops: None")

    bads = diag.get("bad_sids") or []
    if bads:
        print(f"  ❌ Malformed sids (non-6char & no dup suffix) ({len(bads)}):")
        for item in bads:
            print(f"      {item['ym']}: bad={item['count']} | samples={item['samples']}")
    else:
        print("  ✅ Malformed sids: None")

    dups = diag.get("dup_sids") or []
    if dups:
        print(f"  ⚠️  Duplicate-code collision sids '(n)' (same security re-exported, need dedup) ({len(dups)}):")
        for item in dups:
            print(f"      {item['ym']}: n={item['count']} | samples={item['samples']}")
    else:
        print("  ✅ Duplicate-code collision sids: None")


def main() -> None:
    load_dotenv()
    ap = argparse.ArgumentParser(description="Parquet data-lake completeness & integrity checker (daily + 1-min tick)")
    ap.add_argument("--root", default=os.getenv("DUCKDATASET", "~/Downloads/quant/parquet"))
    ap.add_argument("--types", nargs="+", default=["stock", "fund", "benchmark"])
    ap.add_argument("--granularity", choices=("daily", "tick", "both"), default="both")
    ap.add_argument("--start-ym", type=int, default=START_YM)
    ap.add_argument("--end-ym", type=int, default=END_YM)
    ap.add_argument("--sample-sids", type=int, default=20, help="Anchor+spread sample sids per quarter for fast tick scan")
    ap.add_argument("--estimate-tick-sids", action="store_true", help="Use noisy sample-presence estimate for tick sid count (default: exact count)")
    ap.add_argument("--json-out", default="", help="Optional path to save full JSON report")
    args = ap.parse_args()

    root = Path(args.root).expanduser().resolve()
    months = expected_months(args.start_ym, args.end_ym)

    # Benchmark calendar is the authoritative monthly trading-day reference
    bench_daily = scan_daily_type(root, "benchmark", args.start_ym, args.end_ym)
    bench_days = {ym: st.days for ym, st in bench_daily.items() if st.days > 0}
    bench_day_sets = {ym: st.day_set for ym, st in bench_daily.items() if st.day_set}
    if not bench_days:
        bench_tick = scan_tick_type(root, "benchmark", args.start_ym, args.end_ym)
        bench_days = {ym: st.days for ym, st in bench_tick.items() if st.days > 0}

    report: Dict[str, Dict] = {}
    if args.granularity in ("daily", "both"):
        for t in args.types:
            st = bench_daily if t == "benchmark" else scan_daily_type(root, t, args.start_ym, args.end_ym)
            diag = diagnose(st, months, bench_days, bench_day_sets=bench_day_sets)
            report[f"daily/{t}"] = diag
            _print_report(f"daily/{t}", diag)

    if args.granularity in ("tick", "both"):
        for t in args.types:
            st = scan_tick_type(
                root, t, args.start_ym, args.end_ym,
                sample_k=args.sample_sids,
                full_sid_count=not args.estimate_tick_sids,
            )
            diag = diagnose(st, months, bench_days)
            report[f"tick/{t}"] = diag
            _print_report(f"tick/{t}", diag)

    if args.json_out:
        out_p = Path(args.json_out).expanduser()
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\nSaved JSON report -> {out_p}")


if __name__ == "__main__":

    """Parquet data-lake completeness & integrity checker for rpc_feed (daily + 1-min tick).

    Detects all four failure modes that previously slipped past ``num_rows == 0`` checks:
    1. MISSING         — month directory / parquet absent;
    2. EMPTY / BROKEN  — 0 rows or unreadable parquet metadata;
    3. INCOMPLETE_DAYS — trading days < benchmark calendar days (e.g. 202309: 8/20d, 202310: 12/17d);
    4. SID_DROP        — active sid count drops >20% below neighboring months (e.g. partial backfill).
    """

    main()

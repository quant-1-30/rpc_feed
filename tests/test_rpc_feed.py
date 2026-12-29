#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import gc
import time
import struct
import shutil
import tempfile
import threading
import asyncio
from pathlib import Path
from decimal import Decimal
from datetime import datetime, timezone

import pytest
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import grpc
import grpc.aio
from google.protobuf import empty_pb2

from rpc_feed.core.feed import bt_feed
from rpc_feed.core.datasets import _providers
from rpc_feed.core.rpc.server import _stream_semaphore
from rpc_feed.core.datasets.provider import (
    Tick,
    Daily,
    Close,
    InstrumentBuffer,
    AdjustBuffer,
    RightBuffer,
)
from rpc_feed.core.gateway.duckdb.operator import DuckDBManager, get_duckdb_manager
import rpc_feed.core.gateway.duckdb.operator as duck_op
from rpc_feed.utils.io import BENCHMARK_SID_MAP, upsert_daily_from_arrow_table
from scripts.build_daily import build_all
from scripts.sync import compact_and_merge
from rpc_feed.core.graph.node.loader import StructUnpacker, TextLoader
from rpc_feed.core.graph.node.format import (
    StructDateParser,
    UniverseDateParser,
    Multiply,
    Dtypes,
)
from rpc_feed.core.graph.node.abnormal import ProcessNa, ProcessInf
from rpc_feed.core.graph.node.writer import ParquetWriter
from rpc_feed.core.rpc.middleware.interceptors.ratelimit import (
    RateLimitInterceptor,
    TokenBucketRateLimiter,
)
from rpc_feed.core.rpc.middleware.interceptors.auth import AuthInterceptor
from rpc_feed.utils.weak_ref import _weak_lru_cache
from bt_protocol.serialize.pb import bt_protocol_service_pb2, bt_protocol_service_pb2_grpc
from bt_protocol.template.duckdb_template import DAILY_TEMPLATE


def test_buffer_isolation_and_singleton_providers():
    b1 = InstrumentBuffer()
    b2 = InstrumentBuffer()
    b1.buf_ratio[0] = 123.45
    assert b1 is not b2
    assert b2.buf_ratio[0] != 123.45
    assert bt_feed is not None
    assert "tick" in _providers and "asset" in _providers
    assert _stream_semaphore._value > 0


def test_schema_range_validation_blocks_dos():
    async def run():
        with pytest.raises(ValueError, match="invalid start_date"):
            async for _ in Tick()(20261301, 20270101, [b"000001"]):
                pass

    asyncio.run(run())


def test_polars_etl_and_daily_sync_and_cache_invalidation():
    tmp = tempfile.mkdtemp(prefix="pytest_rpc_feed_")
    mgr = get_duckdb_manager()
    orig_root = mgr.dataset_root
    mgr.dataset_root = Path(tmp)
    try:
        stock_root = os.path.join(tmp, "stock")
        pw = ParquetWriter(**{"root_path": stock_root, "incr": True})

        # 1. 000001 and 000099
        df1 = pl.DataFrame({
            "datetime": pl.Series(["2026-03-10 09:31:00", "2026-03-10 09:31:00"]).str.to_datetime(),
            "sid": ["000001", "000099"],
            "tick": [1773106260, 1773106260],
            "open": [100, 200], "high": [100, 200], "low": [100, 200], "close": [100, 200],
            "volume": [1000, 2000], "amount": [10000, 20000],
        })
        pw._write_parquet(df1)

        # 2. update 000099 minute and update daily via ParquetWriter
        df2 = pl.DataFrame({
            "datetime": pl.Series(["2026-03-10 09:31:00"]).str.to_datetime(),
            "sid": ["000099"],
            "tick": [1773106260],
            "open": [999], "high": [999], "low": [999], "close": [999],
            "volume": [9000], "amount": [90000],
        })
        pw._write_parquet(df2)

        req_100 = [f"{i:06d}".encode("utf-8") for i in range(1, 101)]

        async def query_daily():
            out = {}
            async for fr in Daily()(20260301, 20260331, req_100):
                b = pa.ipc.open_stream(fr.payload).read_next_batch()
                for s, c in zip(b.column("sid").to_pylist(), b.column("close").to_pylist()):
                    out[s] = c
            return out

        res = asyncio.run(query_daily())
        assert res[b"000001"] == 100
        assert res[b"000099"] == 999

        # 3. Spider float staging -> compact_and_merge -> SyncDataset + daily/
        spider_src = Path(tmp) / "spider_staging"
        sdir = spider_src / "year=2026" / "quarter=Q3" / "sid=1A0001" / "date=202608"
        sdir.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.table({
                "amount": [500000.0],
                "close": [3250.12345],
                "datetime": pa.array([1786066200000], type=pa.timestamp("ms", tz="UTC")),
                "high": [3260.5],
                "low": [3240.25],
                "open": [3255.0],
                "tick": [1786066200],
                "volume": [10000],
            }),
            sdir / "daily_benchmark_20260807_0.parquet",
        )
        bm_root = Path(tmp) / "benchmark"
        assert compact_and_merge(spider_src, bm_root) == 1
        assert not any(spider_src.rglob("*.parquet"))

        async def query_bm_daily():
            out = {}
            async for fr in Daily()(20260801, 20260831, [b"1A0001"]):
                b = pa.ipc.open_stream(fr.payload).read_next_batch()
                for s, c in zip(b.column("sid").to_pylist(), b.column("close").to_pylist()):
                    out[s] = c
            return out

        bm_res = asyncio.run(query_bm_daily())
        assert bm_res[b"1A0001"] == 325012345
    finally:
        mgr.dataset_root = orig_root
        shutil.rmtree(tmp, ignore_errors=True)


def _write_minute_parquet(sid_dir: Path, rows: list, tz_aware: bool, name: str = "part-0.parquet") -> None:
    """写入一个分钟 parquet 文件 (8 物理列, 与数据湖两种 schema 代对齐)."""
    sid_dir.mkdir(parents=True, exist_ok=True)
    ts_type = pa.timestamp("ms", tz="UTC") if tz_aware else pa.timestamp("ms")
    tbl = pa.table(
        {
            "amount": pa.array([r["amount"] for r in rows], pa.int64()),
            "close": pa.array([r["close"] for r in rows], pa.int64()),
            "datetime": pa.array([r["dt"] for r in rows], ts_type),
            "high": pa.array([r["high"] for r in rows], pa.int64()),
            "low": pa.array([r["low"] for r in rows], pa.int64()),
            "open": pa.array([r["open"] for r in rows], pa.int64()),
            "tick": pa.array([int(r["dt"].timestamp()) for r in rows], pa.int64()),
            "volume": pa.array([r["volume"] for r in rows], pa.int64()),
        }
    )
    pq.write_table(tbl, sid_dir / name)


def test_build_daily_backfill_mtime_skip_and_force():
    tmp = tempfile.mkdtemp(prefix="pytest_rpc_feed_")
    try:
        stock_root = Path(tmp) / "stock"

        # 000001: naive UTC (旧 schema 代), 两个交易日各 3 根 bar
        _write_minute_parquet(
            stock_root / "year=2026" / "quarter=Q1" / "sid=000001" / "date=202603",
            [
                {"dt": datetime(2026, 3, 10, 1, 31), "open": 100, "high": 105, "low": 99, "close": 103, "volume": 1000, "amount": 100000},
                {"dt": datetime(2026, 3, 10, 2, 0), "open": 103, "high": 106, "low": 102, "close": 104, "volume": 2000, "amount": 200000},
                {"dt": datetime(2026, 3, 10, 7, 0), "open": 104, "high": 107, "low": 103, "close": 106, "volume": 3000, "amount": 300000},
                {"dt": datetime(2026, 3, 11, 1, 31), "open": 200, "high": 205, "low": 199, "close": 203, "volume": 100, "amount": 10000},
                {"dt": datetime(2026, 3, 11, 2, 0), "open": 203, "high": 206, "low": 202, "close": 204, "volume": 200, "amount": 20000},
                {"dt": datetime(2026, 3, 11, 7, 0), "open": 204, "high": 207, "low": 203, "close": 206, "volume": 300, "amount": 30000},
            ],
            tz_aware=False,
        )
        # 000099: tz-aware UTC (新 schema 代), 一个交易日 2 根 bar -> 与上者混合代扫描
        _write_minute_parquet(
            stock_root / "year=2026" / "quarter=Q1" / "sid=000099" / "date=202603",
            [
                {"dt": datetime(2026, 3, 10, 1, 31, tzinfo=timezone.utc), "open": 300, "high": 305, "low": 299, "close": 303, "volume": 10, "amount": 1000},
                {"dt": datetime(2026, 3, 10, 7, 0, tzinfo=timezone.utc), "open": 304, "high": 306, "low": 303, "close": 306, "volume": 20, "amount": 2000},
            ],
            tz_aware=True,
        )

        # 1. 全量回填: 1 个月度文件, OHLCV 逐项断言 (arg_min/arg_max/max/min/sum)
        assert build_all(Path(tmp), types=["stock"]) == 1
        daily_file = Path(tmp) / "daily" / "stock" / "year=2026" / "quarter=Q1" / "date=202603" / "part-0.parquet"
        got = {(r["sid"], r["day"]): r for r in pq.read_table(daily_file).to_pylist()}
        assert set(got) == {("000001", 20260310), ("000001", 20260311), ("000099", 20260310)}
        r1 = got[("000001", 20260310)]
        assert (r1["open"], r1["high"], r1["low"], r1["close"]) == (100, 107, 99, 106)
        assert r1["volume"] == Decimal(6000) and r1["amount"] == Decimal(600000)
        r1b = got[("000001", 20260311)]
        assert (r1b["open"], r1b["high"], r1b["low"], r1b["close"]) == (200, 207, 199, 206)
        assert r1b["volume"] == Decimal(600) and r1b["amount"] == Decimal(60000)
        r99 = got[("000099", 20260310)]
        assert (r99["open"], r99["high"], r99["low"], r99["close"]) == (300, 306, 299, 306)
        assert r99["volume"] == Decimal(30) and r99["amount"] == Decimal(3000)

        # 2. mtime 失效检测: 不 force 重跑应整体跳过 (daily 未被重写)
        mtime_before = daily_file.stat().st_mtime
        assert build_all(Path(tmp), types=["stock"]) == 0
        assert daily_file.stat().st_mtime == mtime_before

        # 3. force 重建: 000099 原地追加增量文件(新交易日) -> 整季重聚合 upsert
        _write_minute_parquet(
            stock_root / "year=2026" / "quarter=Q1" / "sid=000099" / "date=202603",
            [
                {"dt": datetime(2026, 3, 12, 1, 31, tzinfo=timezone.utc), "open": 400, "high": 405, "low": 399, "close": 403, "volume": 40, "amount": 4000},
                {"dt": datetime(2026, 3, 12, 7, 0, tzinfo=timezone.utc), "open": 403, "high": 406, "low": 402, "close": 406, "volume": 50, "amount": 5000},
            ],
            tz_aware=True,
            name="day_20260312_0.parquet",
        )
        assert build_all(Path(tmp), types=["stock"], force=True) == 1
        got = {(r["sid"], r["day"]): r for r in pq.read_table(daily_file).to_pylist()}
        r12 = got[("000099", 20260312)]
        assert (r12["open"], r12["high"], r12["low"], r12["close"]) == (400, 406, 399, 406)
        assert r12["volume"] == Decimal(90) and r12["amount"] == Decimal(9000)
        # 旧行保留: 整季聚合 + (sid, day) 级 upsert, 而非整文件覆盖
        assert got[("000001", 20260310)]["close"] == 106
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_grpc_aio_interceptors():
    class DummyServicer(bt_protocol_service_pb2_grpc.btDataFeedServicer):
        async def HeartBeat(self, request, context):
            return empty_pb2.Empty()

    async def run():
        rl = RateLimitInterceptor(TokenBucketRateLimiter(rate=0.0, capacity=1))
        auth = AuthInterceptor(expected_token="secret")
        srv = grpc.aio.server(interceptors=[auth, rl])
        bt_protocol_service_pb2_grpc.add_btDataFeedServicer_to_server(DummyServicer(), srv)
        port = srv.add_insecure_port("127.0.0.1:0")
        await srv.start()
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as ch:
            stub = bt_protocol_service_pb2_grpc.btDataFeedStub(ch)
            with pytest.raises(grpc.aio.AioRpcError) as exc1:
                await stub.HeartBeat(empty_pb2.Empty())
            assert exc1.value.code() == grpc.StatusCode.UNAUTHENTICATED

            await stub.HeartBeat(empty_pb2.Empty(), metadata=(("authorization", "secret"),))

            with pytest.raises(grpc.aio.AioRpcError) as exc2:
                await stub.HeartBeat(empty_pb2.Empty(), metadata=(("authorization", "secret"),))
            assert exc2.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
        await srv.stop(0)

    asyncio.run(run())


def test_weak_lru_cache_dead_ref_eviction():
    class Item:
        pass

    @_weak_lru_cache(maxsize=1)
    def compute(x):
        return id(x)

    a = Item()
    compute(a)
    del a
    gc.collect()
    b = Item()
    assert compute(b) == id(b)


def test_cython_so_freshness_and_audit_guards(monkeypatch):
    repo_root = Path(__file__).resolve().parent.parent
    for pyx in (repo_root / "rpc_feed").rglob("*.pyx"):
        so_files = list(pyx.parent.glob(f"{pyx.stem}.*.so"))
        assert so_files, f"Missing compiled .so for {pyx}"
        so_mtime = max(s.stat().st_mtime for s in so_files)
        assert so_mtime >= pyx.stat().st_mtime, f"Stale .so for {pyx}"
        pxd = pyx.with_suffix(".pxd")
        if pxd.exists():
            assert so_mtime >= pxd.stat().st_mtime, f"Stale .so vs {pxd}"

    # @singleton preserves class identity and isolates subclasses
    assert isinstance(get_duckdb_manager(), DuckDBManager)
    from rpc_feed.utils.wrapper import singleton
    @singleton
    class _BaseS:
        pass
    class _SubS(_BaseS):
        pass
    assert _BaseS() is not _SubS()
    assert isinstance(_SubS(), _SubS)

    # AuthInterceptor fails fast when token is missing
    monkeypatch.delenv("GRPC_AUTH_TOKEN", raising=False)
    with pytest.raises(ValueError, match="GRPC_AUTH_TOKEN"):
        AuthInterceptor()

    # _parse_date unifies YYYYMMDD and epoch seconds to +08:00
    from rpc_feed.core.gateway.duckdb.utils import preprocess_req
    meta = preprocess_req({"start_date": 1704038400, "end_date": 20240101, "sid": [b"000001"]})
    assert meta["start_str"].endswith("+08:00")
    assert meta["end_str"].endswith("+08:00")


def test_benchmark_sid_map_and_writer_validation(tmp_path):
    """TextLoader.sid_map normalizes benchmark CSV codes and ParquetWriter blocks unmapped sids."""
    csv_path = tmp_path / "bench.csv"
    csv_path.write_text(
        "日期,代码,开盘价,最高价,最低价,收盘价,成交量,成交金额\n"
        "2026-01-05 09:31:00,SH.000001,3986.97,3990.29,3986.8899,3986.8899,100,1000\n"
        "2026-01-05 09:32:00,SH.000688,1360.9,1366.75,1360.9,1366.13,100,1000\n"
        "2026-01-05 09:33:00,SZ.399001,13633.6,13650.9,13633.6,13650.9,100,1000\n"
        "2026-01-05 09:34:00,SZ.399006,3229.9,3234.1,3229.9,3234.1,100,1000\n"
        "2026-01-05 09:35:00,1A0001,3987.0,3988.0,3986.0,3987.5,100,1000\n"
        "2026-01-05 09:36:00,2A01,13650.0,13651.0,13649.0,13650.5,100,1000\n",
        encoding="utf-8",
    )
    loader = TextLoader(
        rename={"日期": "datetime", "代码": "sid", "开盘价": "open", "最高价": "high", "最低价": "low", "收盘价": "close", "成交量": "volume", "成交金额": "amount"},
        sid_map=BENCHMARK_SID_MAP,
    )
    df = loader.next(str(csv_path))
    assert df["sid"].to_list() == ["1A0001", "1B0688", "2A01", "399006", "1A0001", "2A01"]

    # ParquetWriter refuses unmapped standard codes under .../benchmark
    bm_dir = tmp_path / "benchmark"
    pw = ParquetWriter(root_path=str(bm_dir), sync_daily=False)
    bad_df = pl.DataFrame({
        "datetime": pl.Series(["2026-01-05 09:31:00"]).str.to_datetime(),
        "sid": ["000688"],
        "tick": [1767576660],
        "open": [100], "high": [100], "low": [100], "close": [100],
        "volume": [100], "amount": [1000],
    })
    with pytest.raises(ValueError, match="invalid benchmark sid"):
        pw._write_parquet(bad_df)

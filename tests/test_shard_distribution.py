"""Розподіл по шардах: оцінка без count(*), таймаут воркера дає часткову відповідь, а не зависання."""
import asyncio
import contextlib

from adapters.outbound.citus_sharding_adapter import _SHARD_ROWS_ESTIMATE_SQL, CitusShardAdapter

PLACEMENTS = [{"shardid": 1, "nodename": "w1", "nodeport": 5432},
              {"shardid": 2, "nodename": "w2", "nodeport": 5432}]


class FakeConn:
    def __init__(self, slow_sizes=False):
        self.slow_sizes = slow_sizes
        self.commands = []

    async def fetch(self, sql, *args, timeout=None):
        if "run_command_on_shards" not in sql:
            return PLACEMENTS
        self.commands.append(args[0])
        if "pg_total_relation_size" in args[0]:
            if self.slow_sizes:
                await asyncio.wait_for(asyncio.sleep(timeout + 1), timeout)   # як asyncpg: TimeoutError
            return [{"shardid": 1, "success": True, "result": "2048"},
                    {"shardid": 2, "success": False, "result": "lock timeout"}]
        return [{"shardid": 1, "success": True, "result": "100"}, {"shardid": 2, "success": True, "result": "300"}]


class FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self, timeout=None):
        @contextlib.asynccontextmanager
        async def cm():
            yield self.conn
        return cm()


def _adapter(conn):
    a = CitusShardAdapter(coordinator=None)
    a._pool = FakePool(conn)
    a.DISTRIBUTION_TIMEOUT = 0.1
    return a


def test_distribution_uses_catalog_estimate_that_survives_stats_reset():
    conn = FakeConn()
    d = asyncio.run(_adapter(conn).distribution())
    assert conn.commands[0] == _SHARD_ROWS_ESTIMATE_SQL and "reltuples" in _SHARD_ROWS_ESTIMATE_SQL
    assert "count(*)" not in " ".join(conn.commands)
    assert d.approximate and d.total_rows == 400
    assert [(s.node, s.rows, s.size_bytes) for s in d.shards] == [("w1:5432", 100, 2048), ("w2:5432", 300, None)]
    assert d.warnings == ["розмір: не вдалося для шардів 2"]


def test_slow_worker_gives_partial_answer_with_warning():
    d = asyncio.run(_adapter(FakeConn(slow_sizes=True)).distribution())
    assert d.total_rows == 400 and all(s.size_bytes is None for s in d.shards)
    assert len(d.warnings) == 1 and d.warnings[0].startswith("розмір: воркери не відповіли")

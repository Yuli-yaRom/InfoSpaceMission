"""Адаптер Citus для демонстрації шардінгу (п. 13) і map-фази (п. 14).

* distribution() — аналог getShardDistribution(): рядки та розмір кожного шарда і вузла;
* explain()      — аналог explain(): "Task Count: 1" (запит за id, один шард) vs "Task Count: N" (усі шарди);
* placements()/run_map() — пряме підключення до кожного воркера в обхід координатора.
"""
import asyncio
import re
import time
from collections import Counter, defaultdict
from typing import Any, Dict, List, Optional, Tuple

import asyncpg

from adapters.outbound.citus_cluster import PgConn
from adapters.outbound.sql_mission_repository import DISTRIBUTION_COLUMN
from application.mission_ports import ClusterHealthPort, ShardingInfoPort, ShardMapPort, WriteRouterPort
from domain.mission_dtos import (
    ExplainDTO, NodeHealthDTO, NodeTotalDTO, ShardDistributionDTO, ShardInfoDTO,
)

_BODY_RE = re.compile(r"^[a-z0-9_-]{1,64}$")
_TASK_COUNT_RE = re.compile(r"Task Count:\s*(\d+)")

# Map-запити: {table} — таблиця-шард на воркері (missions_102008) або missions на координаторі
_SQL = {
    "decades": """
        SELECT (launch_year / 10) * 10 AS decade,
               count(*) AS total,
               count(*) FILTER (WHERE upper(status) = 'COMPLETED') AS completed,
               count(*) FILTER (WHERE upper(status) = 'FAILED') AS failed
        FROM {table} WHERE created_at <= $1 GROUP BY 1""",
    "terms": """
        SELECT lower(celestial_body_id) AS body, w AS term, count(*) AS cnt
        FROM {table}, regexp_split_to_table(lower(report), '[^a-z]+') AS w
        WHERE w <> '' AND created_at <= $1 GROUP BY 1, 2""",
}

# Оцінка рядків шарда без читання таблиці. n_live_tup (статистика) точний і свіжий, але обнуляється після
# аварійної зупинки вузла чи перемикання на репліку: тоді шард у 65 млн рядків показувався б як «81 725».
# Ознака обнулення — жодної позначки vacuum/analyze у статистиці; тоді беремо reltuples із каталогу (він
# переживає перезапуск і реплікується) плюс те, що вставлено після обнулення.
_SHARD_ROWS_ESTIMATE_SQL = """SELECT CASE
    WHEN s.relid IS NULL THEN greatest(c.reltuples, 0)::bigint
    WHEN coalesce(s.last_vacuum, s.last_autovacuum, s.last_analyze, s.last_autoanalyze) IS NULL
         AND c.reltuples > 0 THEN c.reltuples::bigint + s.n_live_tup
    ELSE s.n_live_tup END
  FROM pg_class c LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid WHERE c.oid = '%s'::regclass"""

_PLACEMENTS_SQL = """
    SELECT s.shardid, n.nodename, n.nodeport
    FROM pg_dist_shard s
    JOIN pg_dist_placement p ON p.shardid = s.shardid
    JOIN pg_dist_node n ON n.groupid = p.groupid
    WHERE s.logicalrelid = 'missions'::regclass
      AND p.shardstate = 1            -- лише активні розміщення (без осиротілих копій)
      AND n.noderole = 'primary' AND n.isactive
    ORDER BY s.shardid"""


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


_NODES_SQL = """
    SELECT n.nodename, n.nodeport, n.groupid,
           (SELECT count(*) FROM pg_dist_placement p JOIN pg_dist_shard s USING (shardid)
             WHERE p.groupid = n.groupid AND s.logicalrelid = 'missions'::regclass) AS shards
    FROM pg_dist_node n
    WHERE n.noderole = 'primary'
    ORDER BY n.groupid"""


class CitusShardAdapter(ShardingInfoPort, ShardMapPort, ClusterHealthPort, WriteRouterPort):
    HEALTH_TIMEOUT = 2.0
    PLACEMENTS_TTL = 10.0   # після перенесення шарду (ребалансування) карта оновиться за ≤ 10 с
    DISTRIBUTION_TIMEOUT = 5.0   # на кожен крок distribution(): сторінка не висить, коли воркер завис

    def __init__(self, coordinator: PgConn):
        self._coord = coordinator
        self._pool: Optional[asyncpg.Pool] = None
        self._nodes: Dict[str, Tuple[str, int]] = {}
        self._known: List[asyncpg.Record] = []   # останній відомий склад кластера
        self._shard_node: Dict[int, str] = {}
        self._shard_node_at = 0.0

    async def _get_pool(self) -> asyncpg.Pool:
        if self._pool is None:
            c = self._coord
            # Записувачі генератора визначають вузли кожної пачки — до 32 одночасних коротких запитів
            self._pool = await asyncpg.create_pool(host=c.host, port=c.port, user=c.user, password=c.password,
                                                   database=c.database, min_size=1, max_size=12)
        return self._pool

    # ---------- WriteRouterPort ----------
    async def nodes_for(self, ids: List[str]) -> List[str]:
        """Шард кожного id рахує координатор тією самою функцією, якою розкладає рядки під час запису
        (~2 мс на 1000 id); шард → вузол — з метаданих, кешованих на PLACEMENTS_TTL."""
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            shards = [r[0] for r in await conn.fetch(
                "SELECT get_shard_id_for_distribution_column('missions', x.id) "
                "FROM unnest($1::text[]) WITH ORDINALITY AS x(id, i) ORDER BY x.i", ids, timeout=10)]
            stale = time.monotonic() - self._shard_node_at > self.PLACEMENTS_TTL
            if stale or any(s not in self._shard_node for s in shards):
                rows = await conn.fetch(
                    "SELECT p.shardid, n.nodename, n.nodeport FROM pg_dist_placement p "
                    "JOIN pg_dist_node n USING (groupid) JOIN pg_dist_shard s USING (shardid) "
                    "WHERE s.logicalrelid = 'missions'::regclass ORDER BY n.nodeid", timeout=10)
                mapping: Dict[int, str] = {}
                for r in rows:   # за кількох копій шарду — перша за nodeid
                    mapping.setdefault(r["shardid"], f"{r['nodename']}:{r['nodeport']}")
                self._shard_node, self._shard_node_at = mapping, time.monotonic()
        return [self._shard_node.get(s, "?") for s in shards]

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()

    # ---------- ClusterHealthPort ----------
    async def _ping(self, host: str, port: int) -> Tuple[bool, Optional[float], Optional[str]]:
        start = time.perf_counter()
        try:
            conn = await asyncpg.connect(host=host, port=port, user=self._coord.user,
                                         password=self._coord.password, database=self._coord.database,
                                         timeout=self.HEALTH_TIMEOUT)
            try:
                await conn.fetchval("SELECT 1", timeout=self.HEALTH_TIMEOUT)
            finally:
                await conn.close()
            return True, round((time.perf_counter() - start) * 1000, 1), None
        except Exception as e:  # noqa: BLE001
            return False, None, f"{type(e).__name__}: {str(e)[:160]}"

    async def health(self) -> List[NodeHealthDTO]:
        """Склад кластера — з метаданих координатора; доступність кожного вузла — прямим
        підключенням (в обхід координатора). Якщо координатор недоступний, беремо останній
        відомий склад."""
        c = self._coord
        coord_up, coord_ms, coord_err = await self._ping(c.host, c.port)
        if coord_up:
            try:
                pool = await self._get_pool()
                async with pool.acquire() as conn:
                    self._known = await conn.fetch(_NODES_SQL, timeout=self.HEALTH_TIMEOUT * 2)
            except Exception as e:  # noqa: BLE001
                coord_err = f"{type(e).__name__}: {str(e)[:160]}"
        coord_shards = sum(r["shards"] for r in self._known if r["groupid"] == 0)
        out = [NodeHealthDTO(node=f"{c.host}:{c.port}", role="coordinator", up=coord_up, latency_ms=coord_ms,
                             shards=coord_shards, error=coord_err)]
        workers = [r for r in self._known if r["groupid"] != 0]
        pings = await asyncio.gather(*(self._ping(r["nodename"], r["nodeport"]) for r in workers))
        for r, (up, ms, err) in zip(workers, pings):
            out.append(NodeHealthDTO(node=f"{r['nodename']}:{r['nodeport']}", role="worker", up=up,
                                     latency_ms=ms, shards=r["shards"], error=err))
        return out

    # ---------- ShardingInfoPort ----------
    async def _per_shard(self, conn: asyncpg.Connection, command: str, what: str,
                         warnings: List[str]) -> Dict[int, int]:
        """run_command_on_shards з таймаутом: зависання одного воркера не блокує всю відповідь."""
        try:
            recs = await conn.fetch("SELECT shardid, success, result FROM run_command_on_shards('missions', $1)",
                                    command, timeout=self.DISTRIBUTION_TIMEOUT)
        except (asyncio.TimeoutError, asyncpg.PostgresError, OSError) as e:
            warnings.append(f"{what}: воркери не відповіли за {self.DISTRIBUTION_TIMEOUT:.0f} с ({type(e).__name__})")
            return {}
        failed = [r["shardid"] for r in recs if not r["success"]]
        if failed:
            warnings.append(f"{what}: не вдалося для шардів {', '.join(map(str, failed))}")
        return {r["shardid"]: int(r["result"]) for r in recs if r["success"] and r["result"] is not None}

    async def distribution(self) -> ShardDistributionDTO:
        """Під навантаженням точний count(*) по всіх шардах і citus_shards (розміри без таймауту)
        могли висіти хвилинами, тож:
        * розміщення шардів — лише каталог координатора (не звертається до воркерів);
        * рядки — n_live_tup зі статистики воркера: не читає таблицю й не чекає блокувань;
        * розмір — pg_total_relation_size з lock_timeout, щоб не чекати на перенесення шарда;
        * кожен крок має таймаут; що не вдалося — порожнє поле й попередження, решта відповіді є."""
        warnings: List[str] = []
        t = self.DISTRIBUTION_TIMEOUT
        pool = await self._get_pool()
        async with pool.acquire(timeout=t) as conn:
            meta = await conn.fetch(_PLACEMENTS_SQL, timeout=t)
            counts = await self._per_shard(conn, _SHARD_ROWS_ESTIMATE_SQL, "кількість рядків", warnings)
            sizes = await self._per_shard(
                conn, "SELECT CASE WHEN set_config('lock_timeout', '1s', true) IS NOT NULL "
                "THEN pg_total_relation_size('%s') END",
                "розмір", warnings)
        shards = [ShardInfoDTO(shard_id=r["shardid"], node=f"{r['nodename']}:{r['nodeport']}",
                               rows=counts.get(r["shardid"]), size_bytes=sizes.get(r["shardid"]))
                  for r in meta]
        per_node: Dict[str, List[ShardInfoDTO]] = defaultdict(list)
        for s in shards:
            per_node[s.node].append(s)
        nodes = [NodeTotalDTO(node=n, shards=len(ss), rows=sum(s.rows or 0 for s in ss))
                 for n, ss in sorted(per_node.items())]
        return ShardDistributionDTO(distribution_column=DISTRIBUTION_COLUMN,
                                    total_rows=sum(s.rows or 0 for s in shards),
                                    shards=shards, nodes=nodes, approximate=True, warnings=warnings)

    async def explain(self, body: str) -> List[ExplainDTO]:
        body = body.lower()
        if not _BODY_RE.match(body):
            raise ValueError("Некоректна назва небесного тіла")
        queries = [
            (f"Запит за тілом ({body})",
             f"SELECT count(*) FROM missions WHERE lower(celestial_body_id) = {_lit(body)}"),
            ("Запит без фільтра", "SELECT count(*) FROM missions"),
        ]
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                f"SELECT id FROM missions WHERE lower(celestial_body_id) = {_lit(body)} LIMIT 1"
            ) or await conn.fetchrow("SELECT id FROM missions LIMIT 1")
            if row:
                queries.append(("Точковий запит за id (ключ розподілу)",
                                f"SELECT * FROM missions WHERE id = {_lit(row['id'])}"))
            out = []
            for label, sql in queries:
                plan = "\n".join(r[0] for r in await conn.fetch("EXPLAIN " + sql))
                m = _TASK_COUNT_RE.search(plan)
                out.append(ExplainDTO(label=label, sql=sql, task_count=int(m.group(1)) if m else None, plan=plan))
        return out

    async def rebalance(self) -> str:
        """Фонове перенесення шардів на вузли з меншою кількістю (Citus 11.1+).
        block_writes: на час копіювання шарда запис у нього блокується (генератор почекає й повторить),
        зате не потрібен wal_level=logical."""
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            job = await conn.fetchval("SELECT citus_rebalance_start(shard_transfer_mode := 'block_writes')")
        return f"Ребалансування запущено (job {job})" if job else "Шарди вже розподілені рівномірно"

    async def rebalance_status(self) -> Dict[str, Any]:
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow("SELECT job_id, state, started_at, finished_at, details::text AS details "
                                      "FROM citus_rebalance_status() ORDER BY job_id DESC LIMIT 1")
        return dict(row) if row else {"state": "немає задач"}

    # ---------- ShardMapPort ----------
    async def placements(self) -> Dict[str, List[str]]:
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(_PLACEMENTS_SQL)
        out: Dict[str, List[str]] = defaultdict(list)
        for r in rows:
            node = f"{r['nodename']}:{r['nodeport']}"
            self._nodes[node] = (r["nodename"], r["nodeport"])
            out[node].append(f"missions_{r['shardid']}")
        return dict(out)

    @staticmethod
    def _fold(job: str, records: List[asyncpg.Record], acc: Any) -> Any:
        if job == "decades":
            for r in records:
                cur = acc.setdefault(int(r["decade"]), [0, 0, 0])
                cur[0] += r["total"]
                cur[1] += r["completed"]
                cur[2] += r["failed"]
        else:
            for r in records:
                acc.setdefault(r["body"], Counter())[r["term"]] += r["cnt"]
        return acc

    @staticmethod
    def _finish(job: str, acc: Any) -> Any:
        return acc if job == "decades" else {b: dict(c) for b, c in acc.items()}

    async def cutoff(self) -> Any:
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            # Запас 2 с: транзакції генератора, що почалися до зрізу, але ще не закомічені,
            # інакше могли б потрапити лише в один із двох підрахунків
            return await conn.fetchval("SELECT now() - interval '2 seconds'")

    async def run_map(self, node: str, shard_tables: List[str], job: str,
                      cutoff: Optional[Any] = None) -> Tuple[int, Any]:
        host, port = self._nodes[node]
        conn = await self._coord.with_host(host, port).connect()  # напряму до воркера
        try:
            acc: Any = {}
            rows = 0
            for table in shard_tables:
                rows += await conn.fetchval(f"SELECT count(*) FROM {_ident(table)} WHERE created_at <= $1", cutoff)
                acc = self._fold(job, await conn.fetch(_SQL[job].format(table=_ident(table)), cutoff), acc)
            return rows, self._finish(job, acc)
        finally:
            await conn.close()

    async def run_on_coordinator(self, job: str, cutoff: Optional[Any] = None) -> Any:
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            return self._finish(job, self._fold(job, await conn.fetch(_SQL[job].format(table="missions"), cutoff), {}))

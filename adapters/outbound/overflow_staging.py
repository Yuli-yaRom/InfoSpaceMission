"""«Перерозподілити на інші вузли»: тимчасова таблиця missions_overflow на живих воркерах.

Чому не просто записати рядки в шарди інших вузлів. Шард рядка визначає хеш id (ключ розподілу), і Citus
шукає рядок лише в його шарді. Рядок, записаний «не туди», не знайшовся б ні за id, ні при поверненні вузла,
а таблиця стала б неузгодженою. Тому рядки вимкненого вузла лягають у ЗВИЧАЙНУ (нерозподілену) таблицю
missions_overflow прямо на живих воркерах (пряме підключення, по черзі між вузлами). Там вони в
безпеці на диску БД і переживають перезапуск застосунку. Пошук їх уже знаходить: генератор індексує
їх в Elasticsearch. Коли вузол повернеться, генератор переносить їх через координатор у missions
(INSERT … ON CONFLICT DO NOTHING) і видаляє з missions_overflow. Перенесення ідемпотентне: обрив між
вставкою й видаленням дасть лише повтор без дублікатів.

Чого це НЕ дає: картку такої місії (GET /api/missions/{id}) і SQL-фільтри до перенесення не видно — у
missions її ще немає. Якщо впаде вузол, що тримає частину missions_overflow, ці рядки чекатимуть уже його.
"""
import itertools
import json
import logging
from typing import Dict, List, Optional, Tuple

import asyncpg

from application.mission_ports import OverflowStagingPort, WriteRouterPort
from domain.mission_dtos import MissionDTO

log = logging.getLogger(__name__)

TABLE = "missions_overflow"
_DDL = (f"CREATE TABLE IF NOT EXISTS {TABLE} (id text PRIMARY KEY, target_node text NOT NULL, "
        f"doc jsonb NOT NULL, staged_at timestamptz NOT NULL DEFAULT now())",
        f"CREATE INDEX IF NOT EXISTS {TABLE}_target ON {TABLE} (target_node, staged_at)")
CHUNK = 5000


class CitusOverflowStaging(OverflowStagingPort):
    def __init__(self, workers: List[Tuple[str, int]], user: str, password: str, database: str,
                 timeout: float = 5.0):
        self._workers = [f"{h}:{p}" for h, p in workers]
        self._creds = dict(user=user, password=password, database=database)
        self._timeout = timeout
        self._rr = itertools.count()
        self._ready: set = set()   # вузли, де таблицю вже створено

    async def _connect(self, node: str) -> asyncpg.Connection:
        host, _, port = node.partition(":")
        conn = await asyncpg.connect(host=host, port=int(port or 5432), timeout=self._timeout, **self._creds)
        if node not in self._ready:
            for ddl in _DDL:
                await conn.execute(ddl)
            self._ready.add(node)
        return conn

    async def stage(self, target_node: str, rows: List[MissionDTO]) -> str:
        candidates = [w for w in self._workers if w != target_node]
        if not candidates:
            raise RuntimeError("немає інших воркерів для тимчасового зберігання")
        start = next(self._rr) % len(candidates)
        errors = []
        for node in candidates[start:] + candidates[:start]:   # по черзі між живими вузлами
            try:
                conn = await self._connect(node)
            except Exception as e:  # noqa: BLE001 — вузол теж недоступний: пробуємо наступний
                errors.append(f"{node}: {type(e).__name__}")
                continue
            try:
                async with conn.transaction():
                    for i in range(0, len(rows), CHUNK):
                        await conn.executemany(
                            f"INSERT INTO {TABLE} (id, target_node, doc) VALUES ($1, $2, $3::jsonb) "
                            f"ON CONFLICT (id) DO NOTHING",
                            [(m.id, target_node, m.model_dump_json()) for m in rows[i:i + CHUNK]])
                return node
            except Exception as e:  # noqa: BLE001
                errors.append(f"{node}: {type(e).__name__}: {str(e)[:100]}")
            finally:
                await conn.close()
        raise RuntimeError("жоден інший воркер не прийняв рядки: " + "; ".join(errors))

    async def counts(self) -> Dict[str, int]:
        out: Dict[str, int] = {}
        for node in self._workers:
            try:
                conn = await self._connect(node)
            except Exception:  # noqa: BLE001 — вузол недоступний: його рядки порахуємо, коли повернеться
                continue
            try:
                for r in await conn.fetch(f"SELECT target_node, count(*) AS n FROM {TABLE} GROUP BY 1"):
                    out[r["target_node"]] = out.get(r["target_node"], 0) + r["n"]
            finally:
                await conn.close()
        return out

    async def take(self, target_node: str, limit: int) -> Tuple[Optional[str], List[MissionDTO]]:
        for node in self._workers:
            if node == target_node:
                continue
            try:
                conn = await self._connect(node)
            except Exception:  # noqa: BLE001
                continue
            try:
                recs = await conn.fetch(f"SELECT doc FROM {TABLE} WHERE target_node = $1 ORDER BY staged_at LIMIT $2",
                                        target_node, limit)
            finally:
                await conn.close()
            if recs:
                return node, [MissionDTO.model_validate(json.loads(r["doc"])) for r in recs]
        return None, []

    async def remove(self, holder: str, ids: List[str]) -> None:
        conn = await self._connect(holder)
        try:
            await conn.execute(f"DELETE FROM {TABLE} WHERE id = ANY($1::text[])", ids)
        finally:
            await conn.close()


class InMemoryOverflowStaging(OverflowStagingPort):
    """Без Citus і в тестах: «вузли» — імена з WriteRouterPort; down — вузли, що не приймають рядки."""

    def __init__(self, nodes: List[str]):
        self.nodes = list(nodes)
        self.down: set = set()
        self._rows: Dict[str, Dict[str, Tuple[str, MissionDTO]]] = {n: {} for n in nodes}   # holder -> id -> (target, row)
        self._rr = itertools.count()

    async def stage(self, target_node: str, rows: List[MissionDTO]) -> str:
        live = [n for n in self.nodes if n != target_node and n not in self.down]
        if not live:
            raise RuntimeError("немає інших живих вузлів")
        holder = live[next(self._rr) % len(live)]
        for m in rows:
            self._rows[holder].setdefault(m.id, (target_node, m))
        return holder

    async def counts(self) -> Dict[str, int]:
        out: Dict[str, int] = {}
        for holder, rows in self._rows.items():
            if holder in self.down:
                continue
            for target, _ in rows.values():
                out[target] = out.get(target, 0) + 1
        return out

    async def take(self, target_node: str, limit: int) -> Tuple[Optional[str], List[MissionDTO]]:
        for holder, rows in self._rows.items():
            if holder in self.down:
                continue
            found = [m for t, m in rows.values() if t == target_node][:limit]
            if found:
                return holder, found
        return None, []

    async def remove(self, holder: str, ids: List[str]) -> None:
        for i in ids:
            self._rows[holder].pop(i, None)


def staging_for(router: Optional[WriteRouterPort]) -> Optional[OverflowStagingPort]:
    """Для адаптерів у пам'яті: імітація з тими самими іменами вузлів, що й у WriteRouterPort."""
    from adapters.outbound.in_memory_shards import NODES, InMemoryShardCluster
    return InMemoryOverflowStaging(NODES) if isinstance(router, InMemoryShardCluster) else None

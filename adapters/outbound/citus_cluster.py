"""Одноразове (ідемпотентне) налаштування кластера Citus (п. 13).

Топологія: координатор (аналог mongos — застосунок підключається тільки до нього)
+ 3 воркери (аналог шардів). Метадані кластера (pg_dist_*) живуть на координаторі —
аналог config server.
"""
import logging
from dataclasses import dataclass
from typing import List, Tuple

import asyncpg
from sqlalchemy.engine import make_url

from adapters.outbound.sql_mission_repository import DISTRIBUTION_COLUMN

log = logging.getLogger(__name__)

SHARD_COUNT = 3  # по одному шарду на кожен з 3 воркерів


@dataclass(frozen=True)
class PgConn:
    host: str
    port: int
    user: str
    password: str
    database: str

    @classmethod
    def from_sqlalchemy_url(cls, url: str) -> "PgConn":
        u = make_url(url)
        return cls(host=u.host or "localhost", port=u.port or 5432, user=u.username or "postgres",
                   password=u.password or "", database=u.database or "postgres")

    def with_host(self, host: str, port: int) -> "PgConn":
        return PgConn(host, port, self.user, self.password, self.database)

    async def connect(self) -> asyncpg.Connection:
        return await asyncpg.connect(host=self.host, port=self.port, user=self.user,
                                     password=self.password, database=self.database, timeout=10)


def parse_workers(spec: str) -> List[Tuple[str, int]]:
    """"citus-worker-1:5432,citus-worker-2:5432" -> [("citus-worker-1", 5432), ...]"""
    out = []
    for item in filter(None, (s.strip() for s in spec.split(","))):
        host, _, port = item.partition(":")
        out.append((host, int(port or 5432)))
    return out


async def _ensure_authinfo(conn: asyncpg.Connection, creds: PgConn) -> None:
    """Ідемпотентно: рядок pg_dist_authinfo з паролем для з'єднань Citus між вузлами."""
    try:
        if not await conn.fetchval("SELECT count(*) FROM pg_dist_authinfo WHERE nodeid = 0 AND rolename = $1",
                                   creds.user):
            await conn.execute("INSERT INTO pg_dist_authinfo (nodeid, rolename, authinfo) VALUES (0, $1, $2)",
                               creds.user, f"password={creds.password}")
    except Exception as e:  # noqa: BLE001
        log.warning("Citus: не вдалося записати pg_dist_authinfo: %s", e)


async def setup_citus(coordinator: PgConn, coordinator_host: str, workers: List[Tuple[str, int]]) -> bool:
    """Повертає False, якщо розширення citus недоступне (звичайний PostgreSQL) — тоді таблиця лишається локальною."""
    conn = await coordinator.connect()
    try:
        if not await conn.fetchval("SELECT count(*) FROM pg_available_extensions WHERE name = 'citus'"):
            log.info("Citus недоступний — працюємо зі звичайною таблицею PostgreSQL")
            return False
        if not await conn.fetchval("SELECT count(*) FROM pg_extension WHERE extname = 'citus'"):
            await conn.execute("CREATE EXTENSION IF NOT EXISTS citus")

        for host, port in workers:  # розширення має бути і на кожному воркері
            try:
                wconn = await coordinator.with_host(host, port).connect()
            except Exception as e:  # noqa: BLE001
                # Воркер, який уже в кластері, налаштований раніше: застосунок стартує і без нього,
                # а моніторинг покаже вузол недоступним. Новий воркер без з'єднання додати неможливо
                if await conn.fetchval("SELECT count(*) FROM pg_dist_node WHERE nodename = $1 AND nodeport = $2",
                                       host, port):
                    log.warning("Citus: воркер %s:%d недоступний (%s) — стартуємо без нього",
                                host, port, type(e).__name__)
                    continue
                raise
            try:
                await wconn.execute("CREATE EXTENSION IF NOT EXISTS citus")
                await _ensure_authinfo(wconn, coordinator)
            finally:
                await wconn.close()

        if not await conn.fetchval("SELECT count(*) FROM pg_dist_node WHERE groupid = 0"):
            await conn.execute("SELECT citus_set_coordinator_host($1, $2)", coordinator_host, coordinator.port)
        if not workers:
            # Один вузол (docker-compose.single.yml): шарди зберігає сам координатор —
            # той самий Citus і ті самі SHARD_COUNT шардів, лише без розподілу по машинах. Так порівняння
            # «1 вузол vs 3 воркери» відрізняється тільки кількістю вузлів
            await conn.execute("SELECT citus_set_node_property($1, $2, 'shouldhaveshards', true)",
                               coordinator_host, coordinator.port)
            log.info("Citus: режим одного вузла — шарди на координаторі")
        # Пароль для з'єднань між вузлами (pg_dist_authinfo, nodeid 0 — для всіх вузлів). Потрібен на
        # КОЖНОМУ вузлі: координатор з'єднується з воркерами, а фоновий процес кожного воркера
        # (відновлення розподілених транзакцій, раз на хвилину) — з координатором, який без пароля не
        # пускає. Citus не копіює цю таблицю на вже додані воркери, тож пишемо її сюди і на кожен воркер
        await _ensure_authinfo(conn, coordinator)

        for host, port in workers:
            exists = await conn.fetchval(
                "SELECT count(*) FROM pg_dist_node WHERE nodename = $1 AND nodeport = $2", host, port)
            if not exists:
                await conn.execute("SELECT citus_add_node($1, $2)", host, port)
                log.info("Citus: додано воркер %s:%d", host, port)

        distributed = await conn.fetchval(
            "SELECT count(*) FROM pg_dist_partition WHERE logicalrelid = 'missions'::regclass")
        if not distributed:
            await conn.execute(
                f"SELECT create_distributed_table('missions', '{DISTRIBUTION_COLUMN}', shard_count => {SHARD_COUNT})")
            log.info("Citus: таблицю missions розподілено за %s на %d шардів", DISTRIBUTION_COLUMN, SHARD_COUNT)
        else:
            # create_distributed_table виконується лише для нової таблиці, тож зміна SHARD_COUNT на наявну
            # таблицю не впливає. Автоматично не перерозподіляємо: alter_distributed_table переписує всю
            # таблицю й блокує запис на весь час (на десятках ГБ — години). Лише попереджаємо
            actual = await conn.fetchval(
                "SELECT count(*) FROM pg_dist_shard WHERE logicalrelid = 'missions'::regclass")
            if actual != SHARD_COUNT:
                log.warning("Citus: таблиця missions має %d шардів, а SHARD_COUNT = %d. Перерозподілити "
                            "(переписує таблицю, блокує запис; див. docs/db_topology.md): "
                            "SELECT alter_distributed_table('missions', shard_count := %d, "
                            "cascade_to_colocated := true);",
                            actual, SHARD_COUNT, SHARD_COUNT)
        await _setup_crew_tables(conn)
        return True
    finally:
        await conn.close()


# Зовнішні ключі екіпажу: (ім'я, визначення). Додаються після розподілу таблиць — Citus не дозволяє
# ключ зі звичайної таблиці на розподілену, а create_all створює mission_crew звичайною
CREW_FOREIGN_KEYS = (
    ("mission_crew_mission_fk", "FOREIGN KEY (mission_id) REFERENCES missions (id) ON DELETE CASCADE"),
    ("mission_crew_astronaut_fk", "FOREIGN KEY (astronaut_id) REFERENCES astronauts (id)"),
)


async def _setup_crew_tables(conn) -> None:
    """astronauts — reference table: маленький довідник, повна копія на кожному вузлі. Тому JOIN екіпажу
    з астронавтами й перевірка зовнішнього ключа виконуються на воркері локально.
    mission_crew — розподілена за mission_id і колокована з missions: екіпаж місії лежить у тому самому
    шарді, що й місія. Запис місії з екіпажем іде в один шард, JOIN за mission_id = id — без обміну між вузлами,
    а ON DELETE CASCADE видаляє екіпаж разом із місією в тому самому шарді."""
    async def distributed(table: str) -> bool:
        return bool(await conn.fetchval(
            "SELECT count(*) FROM pg_dist_partition WHERE logicalrelid = $1::regclass", table))

    if not await distributed("astronauts"):
        await conn.execute("SELECT create_reference_table('astronauts')")
        log.info("Citus: astronauts — reference table (копія на кожному вузлі)")
    if not await distributed("mission_crew"):
        await conn.execute("SELECT create_distributed_table('mission_crew', 'mission_id', colocate_with => 'missions')")
        log.info("Citus: mission_crew розподілено за mission_id, колоковано з missions")
    for name, definition in CREW_FOREIGN_KEYS:
        # Перевіряємо заздалегідь: ALTER поширюється на всі шарди і без одного воркера не виконався б
        if not await conn.fetchval("SELECT count(*) FROM pg_constraint WHERE conname = $1", name):
            await conn.execute(f"ALTER TABLE mission_crew ADD CONSTRAINT {name} {definition}")
            log.info("Citus: додано зовнішній ключ %s", name)

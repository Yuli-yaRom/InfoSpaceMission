"""SQL-адаптер основного сховища (PostgreSQL / Citus через SQLAlchemy async + asyncpg).
Працює з будь-якою БД, яку підтримує SQLAlchemy async (у тестах — SQLite через aiosqlite).

Ключ шардування (п. 13): id (UUIDv4) з хеш-розподілом Citus — рівномірно по шардах,
а пошук місії за id іде рівно в один шард. Обґрунтування й заміри — docs/db_topology.md.
"""
import logging
import time
from datetime import datetime
from typing import AsyncIterator, List, Optional

import asyncpg
from sqlalchemy import delete, func, or_, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.orm import selectinload

from adapters.outbound.orm_models import AgencyRow, AstronautRow, Base, CelestialBodyRow, CrewRow, MissionRow
from adapters.outbound.reference_data import AGENCIES, ASTRONAUTS, BODIES
from application.mission_ports import AstronautRepositoryPort, MissionRepositoryPort
from domain.mission_dtos import (
    AstronautDTO, AstronautMissionDTO, AstronautMissionsPageDTO, MissionDetailsDTO, MissionDTO, MissionFilter,
)

DISTRIBUTION_COLUMN = "id"
# Порядок колонок для COPY / INSERT … VALUES; created_at заповнює БД (DEFAULT now())
COLUMNS = ("id", "name", "type", "status", "agency_id", "celestial_body_id", "launch_year",
           "description", "report")
CREW_COLUMNS = ("mission_id", "astronaut_id", "role", "position", "launch_year")
_MAX_PARAMS = 32_000
# Екіпаж читається разом із місією: окремий запит до mission_crew за id сторінки місій (без N+1)
_WITH_CREW = selectinload(MissionRow.crew)


def _chunks(items: list, size: int):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def _values_insert(rows: int, columns=COLUMNS, table: str = "missions", key: str = "id") -> str:
    n = len(columns)
    values = ",".join("(" + ",".join(f"${r * n + c + 1}" for c in range(n)) + ")" for r in range(rows))
    return (f"INSERT INTO {table} ({', '.join(columns)}) VALUES {values} "
            f"ON CONFLICT ({key}) DO NOTHING")


def _crew_rows(missions: List[MissionDTO]) -> List[tuple]:
    return [(m.id, c.astronaut_id, c.role, i, m.launch_year) for m in missions for i, c in enumerate(m.crew)]

log = logging.getLogger(__name__)

# Citus за замовчуванням тримає між транзакціями лише 1 з'єднання координатора з кожним воркером.
# COPY у кілька шардів одного воркера відкриває кілька з'єднань на нього (замір нижче — з 12 шардами,
# по 4 на воркер) — без кешу кожна пачка заново встановлювала
# SSL-з'єднання й запускала процеси на воркерах (замір: ~2 с на пачку з 1000 рядків, CPU воркерів 100+ %).
# Для звичайного PostgreSQL параметр із крапкою — просто невідомий користувацький параметр, він не заважає
CITUS_SESSION_SETTINGS = {"citus.max_cached_conns_per_worker": "16"}
VACUUM_TIMEOUT_S = 24 * 3600


class SqlMissionRepository(MissionRepositoryPort):
    def __init__(self, url: str = "postgresql+asyncpg://space:space@localhost:5432/space",
                 engine: Optional[AsyncEngine] = None):
        self._engine = engine or create_async_engine(
            url, pool_pre_ping=True,
            connect_args={"server_settings": CITUS_SESSION_SETTINGS} if url.startswith("postgresql") else {})
        self._session = async_sessionmaker(self._engine, expire_on_commit=False)
        self._ready_indexes: set = set()   # індекси з BACKGROUND_INDEXES, що вже готові
        # Окремий пул asyncpg для масового запису (COPY) і службових команд (VACUUM, розмір).
        # Лише для PostgreSQL; на SQLite (тести) ті самі методи йдуть через SQLAlchemy Core
        self._pg_pool: Optional[asyncpg.Pool] = None
        self._is_citus: Optional[bool] = None
        self._sample_pct = 0.001   # % сторінок для sample_ids; росте, якщо таблиця мала

    @property
    def engine(self) -> AsyncEngine:
        return self._engine

    async def init_schema(self) -> None:
        async with self._engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            if conn.dialect.name == "postgresql":
                # Міграція для бази, створеної до появи created_at. Спершу перевіряємо, чи вона потрібна:
                # Citus поширює ALTER на всі шарди, тож навіть зайвий ALTER не виконався б без одного воркера
                has_column = (await conn.execute(text(
                    "SELECT count(*) FROM pg_attribute WHERE attrelid = 'missions'::regclass "
                    "AND attname = 'created_at' AND NOT attisdropped"))).scalar_one()
                if not has_column:
                    await conn.execute(text("ALTER TABLE missions ADD COLUMN "
                                            "created_at timestamptz NOT NULL DEFAULT now()"))
        # merge: немає такого рядка — INSERT, змінився — UPDATE, такий самий — нічого
        async with self._session.begin() as s:
            for a in AGENCIES:
                await s.merge(AgencyRow(**a.model_dump()))
            for b in BODIES:
                await s.merge(CelestialBodyRow(**b.model_dump()))
        await self._merge_astronauts()

    async def _merge_astronauts(self) -> None:
        """У Citus astronauts — reference table: запис у неї йде на всі вузли й не вдасться без одного
        воркера. Тож пишемо лише відмінності від довідника, а помилка запису не зупиняє старт."""
        wanted = {a.id: a.model_dump(exclude={"links"}) for a in ASTRONAUTS}
        try:
            async with self._session.begin() as s:
                have = {r.id: r for r in (await s.scalars(select(AstronautRow))).all()}
                changed = [d for i, d in wanted.items()
                           if i not in have or have[i].to_dto().model_dump(exclude={"links"}) != d]
                for d in changed:
                    await s.merge(AstronautRow(**d))
            if changed:
                log.info("Довідник астронавтів: оновлено %d записів", len(changed))
        except Exception as e:  # noqa: BLE001
            log.warning("Довідник астронавтів не оновлено (%s: %s) — спробуємо на наступному старті",
                        type(e).__name__, e)

    async def close(self) -> None:
        if self._pg_pool is not None:
            await self._pg_pool.close()
        await self._engine.dispose()

    @property
    def _is_pg(self) -> bool:
        return self._engine.dialect.name == "postgresql"

    async def _pg(self) -> asyncpg.Pool:
        if self._pg_pool is None:
            u = self._engine.url
            self._pg_pool = await asyncpg.create_pool(
                host=u.host or "localhost", port=u.port or 5432, user=u.username, password=u.password,
                database=u.database, min_size=1, max_size=40, server_settings=CITUS_SESSION_SETTINGS,
                # Зависла операція (напр. вузол «завис», а не впав) не блокує генератор назавжди
                command_timeout=120)
        return self._pg_pool

    @staticmethod
    def _where(stmt, flt: Optional[MissionFilter]):
        if flt is None:
            return stmt
        # Значення в БД канонічні (MissionCreateRequest: тип і статус — великими, тіло — малими), тож
        # порівнюємо з колонкою як є. lower(колонка) = … не давав планувальнику оцінити вибірковість, і
        # type=CREWED&status=ACTIVE&offset=200 на 190 млн рядків ішов 19 с замість ~1 с
        if flt.body:
            stmt = stmt.where(MissionRow.celestial_body_id == flt.body.lower())
        if flt.type:
            stmt = stmt.where(MissionRow.type == flt.type.upper())
        if flt.status:
            stmt = stmt.where(MissionRow.status == flt.status.upper())
        if flt.year_from is not None:
            stmt = stmt.where(MissionRow.launch_year >= flt.year_from)
        if flt.year_to is not None:
            stmt = stmt.where(MissionRow.launch_year <= flt.year_to)
        return stmt

    async def save(self, mission: MissionDTO) -> None:
        await self.save_many([mission])

    async def save_many(self, missions: List[MissionDTO]) -> None:
        # Місія й екіпаж — одна транзакція (у Citus — той самий шард, бо таблиці колоковані)
        async with self._session.begin() as s:
            s.add_all(MissionRow.from_dto(m) for m in missions)
            await s.flush()   # спершу місії: на них посилається зовнішній ключ екіпажу
            s.add_all(c for m in missions for c in CrewRow.for_mission(m))

    async def find_by_id(self, mission_id: str) -> Optional[MissionDTO]:
        # Фільтр за колонкою розподілу -> Citus маршрутизує запит рівно в один шард
        async with self._session() as s:
            row = await s.get(MissionRow, mission_id, options=[_WITH_CREW])
            return row.to_dto() if row else None

    async def find_details(self, mission_id: str) -> Optional[MissionDetailsDTO]:
        # selectinload — окремі короткі запити до довідників замість JOIN розподіленої таблиці зі звичайними.
        # Екіпаж: запит до mission_crew з тим самим mission_id іде в той самий шард, а астронавти —
        # з reference table (у Citus копія є на кожному вузлі)
        stmt = (select(MissionRow).where(MissionRow.id == mission_id)
                .options(selectinload(MissionRow.agency), selectinload(MissionRow.celestial_body),
                         selectinload(MissionRow.crew).selectinload(CrewRow.astronaut)))
        async with self._session() as s:
            row = (await s.scalars(stmt)).one_or_none()
            return row.to_details() if row else None

    async def find_by_ids(self, ids: List[str]) -> List[MissionDTO]:
        if not ids:
            return []
        stmt = select(MissionRow).where(MissionRow.id.in_(ids)).options(_WITH_CREW)
        async with self._session() as s:
            return [r.to_dto() for r in (await s.scalars(stmt)).all()]

    async def find_by_filters(self, flt: MissionFilter) -> List[MissionDTO]:
        # asc — точне дзеркало desc (у межах року назви йдуть Я→А): тоді той самий індекс
        # ix_missions_year_name_id читається просто у зворотному напрямі, і обидва варіанти — мілісекунди.
        # Звичайний «рік ↑, назва ↑» потребував би сортування ~1 млн рядків року в кожному шарді (десятки секунд)
        # або ще одного індексу на ~18 ГБ
        stmt = (self._where(select(MissionRow), flt)
                .order_by(*self._order(flt))
                .offset(flt.offset).limit(flt.limit).options(_WITH_CREW))
        async with self._session() as s:
            return [r.to_dto() for r in (await s.scalars(stmt)).all()]

    @staticmethod
    def _order(flt: MissionFilter):
        return ((MissionRow.launch_year.asc(), MissionRow.name.desc(), MissionRow.id.desc()) if flt.order == "asc"
                else (MissionRow.launch_year.desc(), MissionRow.name, MissionRow.id))

    async def find_by_text(self, words: List[str], flt: MissionFilter, timeout_s: float) -> List[MissionDTO]:
        # Без індексу: ILIKE перебирає рядки в порядку індексу сторінки, доки не набере сторінку збігів.
        # Часті слова (rover, landed) — десятки–сотні мс; рідкісні — повний перебір, тому statement_timeout
        stmt = self._where(select(MissionRow), flt)
        for w in words:
            pat = "%" + w.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            stmt = stmt.where(or_(MissionRow.name.ilike(pat, escape="\\"),
                                  MissionRow.report.ilike(pat, escape="\\"),
                                  MissionRow.description.ilike(pat, escape="\\")))
        stmt = stmt.order_by(*self._order(flt)).offset(flt.offset).limit(flt.limit).options(_WITH_CREW)
        async with self._session() as s:
            await s.execute(text(f"SET LOCAL statement_timeout = {int(timeout_s * 1000)}"))
            return [r.to_dto() for r in (await s.scalars(stmt)).all()]

    async def count(self, flt: Optional[MissionFilter] = None) -> int:
        stmt = self._where(select(func.count()).select_from(MissionRow), flt)
        async with self._session() as s:
            return int((await s.execute(stmt)).scalar_one())

    async def count_up_to(self, flt: MissionFilter, cap: int) -> int:
        # SELECT count(*) FROM (SELECT 1 … LIMIT cap): Citus шле LIMIT у кожен шард, і кожен зупиняється
        # на cap збігах, замість рахувати всі (40–70 с на 190 млн рядків)
        sub = self._where(select(MissionRow.id), flt).limit(cap).subquery()
        async with self._session() as s:
            return int((await s.execute(select(func.count()).select_from(sub))).scalar_one())

    async def iter_batches(self, batch_size: int = 1000) -> AsyncIterator[List[MissionDTO]]:
        last_id = ""
        while True:
            stmt = (select(MissionRow).where(MissionRow.id > last_id)
                    .order_by(MissionRow.id).limit(batch_size).options(_WITH_CREW))
            async with self._session() as s:
                rows = (await s.scalars(stmt)).all()
            if not rows:
                return
            last_id = rows[-1].id
            yield [r.to_dto() for r in rows]

    # ---------- Масовий запис і модифікації (навантажувальне тестування) ----------
    async def insert_bulk(self, missions: List[MissionDTO], idempotent: bool = False) -> int:
        if not missions:
            return 0
        if not self._is_pg:
            return await self._insert_core(missions, idempotent)
        pool = await self._pg()
        async with pool.acquire() as conn:
            if idempotent:
                # Повтор після збою: якщо попередня спроба таки закомітилась, а відповідь загубилась,
                # ці id уже є — пропускаємо їх. Багаторядковий INSERT … VALUES: Citus маршрутизує
                # кожен рядок у свій шард. (INSERT … SELECT FROM unnest($1::text[], …) з параметрами
                # Citus 12.1 виконує некоректно — вставляє 1 рядок замість пачки; перевірено на кластері.)
                # Не більше ~3000 рядків на запит: ліміт PostgreSQL — 32767 параметрів
                added = 0
                async with conn.transaction():
                    for chunk in _chunks(missions, _MAX_PARAMS // len(COLUMNS)):
                        status = await conn.execute(_values_insert(len(chunk)),
                                                    *[getattr(m, c) for m in chunk for c in COLUMNS])
                        added += int(status.split()[-1])   # "INSERT 0 <кількість доданих>"
                    for chunk in _chunks(_crew_rows(missions), _MAX_PARAMS // len(CREW_COLUMNS)):
                        await conn.execute(
                            _values_insert(len(chunk), CREW_COLUMNS, "mission_crew", "mission_id, astronaut_id"),
                            *[v for row in chunk for v in row])
                return added
            else:
                # COPY — найшвидший спосіб запису в PostgreSQL; координатор Citus розкладає
                # рядки по шардах за хешем id. Пачка атомарна (місії й екіпажі): або вся, або нічого.
                # Екіпаж колокований із місією, тож його рядки йдуть у ті самі шарди тими самими з'єднаннями
                async with conn.transaction():
                    await conn.copy_records_to_table(
                        "missions", columns=list(COLUMNS),
                        records=[tuple(getattr(m, c) for c in COLUMNS) for m in missions])
                    crew = _crew_rows(missions)
                    if crew:
                        await conn.copy_records_to_table("mission_crew", columns=list(CREW_COLUMNS), records=crew)
                return len(missions)

    async def _insert_core(self, missions: List[MissionDTO], idempotent: bool) -> int:
        if self._engine.dialect.name == "sqlite":
            from sqlalchemy.dialects.sqlite import insert as dialect_insert
        else:
            from sqlalchemy.dialects.postgresql import insert as dialect_insert
        stmt = dialect_insert(MissionRow.__table__)
        crew_stmt = dialect_insert(CrewRow.__table__)
        if idempotent:
            stmt = stmt.on_conflict_do_nothing(index_elements=["id"])
            crew_stmt = crew_stmt.on_conflict_do_nothing(index_elements=["mission_id", "astronaut_id"])
        async with self._engine.begin() as conn:
            added = (await conn.execute(stmt, [m.model_dump(include=set(COLUMNS)) for m in missions])).rowcount
            crew = _crew_rows(missions)
            if crew:
                await conn.execute(crew_stmt, [dict(zip(CREW_COLUMNS, row)) for row in crew])
            return added

    async def update_status(self, ids: List[str], status: str) -> int:
        if not ids:
            return 0
        # Фільтр за колонкою розподілу: Citus надсилає UPDATE лише в шарди, де ці id лежать
        stmt = update(MissionRow).where(MissionRow.id.in_(ids)).values(status=status)
        async with self._engine.begin() as conn:
            return (await conn.execute(stmt)).rowcount or 0

    async def update_status_by_filter(self, flt: MissionFilter, status: str) -> int:
        stmt = self._where(update(MissionRow), flt).values(status=status)
        async with self._engine.begin() as conn:
            return (await conn.execute(stmt)).rowcount or 0

    async def delete_ids(self, ids: List[str]) -> int:
        if not ids:
            return 0
        async with self._engine.begin() as conn:
            if not self._is_pg:   # у PostgreSQL екіпаж видаляє зовнішній ключ (ON DELETE CASCADE)
                await conn.execute(delete(CrewRow).where(CrewRow.mission_id.in_(ids)))
            return (await conn.execute(delete(MissionRow).where(MissionRow.id.in_(ids)))).rowcount or 0

    async def delete_by_filter(self, flt: MissionFilter) -> int:
        async with self._engine.begin() as conn:
            if not self._is_pg:
                await conn.execute(delete(CrewRow).where(
                    CrewRow.mission_id.in_(self._where(select(MissionRow.id), flt).scalar_subquery())))
            return (await conn.execute(self._where(delete(MissionRow), flt))).rowcount or 0

    async def delete_all(self) -> None:
        async with self._engine.begin() as conn:
            if self._is_pg:
                # Citus виконує TRUNCATE на кожному шарді; місце на диску звільняється одразу
                await conn.execute(text("TRUNCATE mission_crew, missions"))
            else:
                await conn.execute(delete(CrewRow))
                await conn.execute(delete(MissionRow))

    CREATED_AT_INDEX = "ix_missions_created_at_brin"
    PAGE_INDEX = "ix_missions_year_name_id"
    # Індекси, які на великій таблиці будуються у фоні після старту (CREATE INDEX CONCURRENTLY — запис не
    # зупиняється). На новій БД сторінковий індекс створює ще create_all (orm_models.MissionRow), а BRIN —
    # тут, бо SQLite його не знає
    BACKGROUND_INDEXES = {
        # Рядки дописуються в кінець таблиці, тож час вставки зростає разом із номером сторінки, і BRIN
        # (мінімум/максимум на кожні 32 сторінки) займає кілобайти замість гігабайтів B-дерева
        CREATED_AT_INDEX: "ON missions USING brin (created_at) WITH (pages_per_range = 32)",
        # Той самий порядок, що й ORDER BY списку місій: LIMIT 20 читає 20 записів індексу замість
        # сортування ~1 млн рядків останнього року в кожному шарді (49 с → мс на 190 млн рядків)
        PAGE_INDEX: "ON missions (launch_year DESC, name, id)",
    }

    async def count_created_between(self, older_s: float, newer_s: float) -> Optional[int]:
        """count(*) за created_at (годинник координатора, now() транзакції вставки). З BRIN-індексом
        читаються лише сторінки останніх секунд — кілька мс навіть на сотнях мільйонів рядків."""
        if not self._is_pg:
            return None   # SQLite (тести) зберігає created_at рядком без часового поясу — тут не міряємо
        if self.CREATED_AT_INDEX not in self._ready_indexes:
            return None   # без індексу це був би повний скан сотень мільйонів рядків щосекунди
        pool = await self._pg()
        async with pool.acquire() as conn:
            return int(await conn.fetchval(
                "SELECT count(*) FROM missions WHERE created_at > now() - make_interval(secs => $1) "
                "AND created_at <= now() - make_interval(secs => $2)", float(older_s), float(newer_s), timeout=10))

    async def ensure_background_indexes(self) -> None:
        """Будує відсутні індекси з BACKGROUND_INDEXES по черзі. CONCURRENTLY — запис під час побудови не
        зупиняється; на 190 млн рядків кожен читає всю таблицю один раз (хвилини)."""
        if not self._is_pg:
            return
        pool = await self._pg()
        for name, definition in self.BACKGROUND_INDEXES.items():
            async with pool.acquire() as conn:
                valid = await conn.fetchval(
                    "SELECT i.indisvalid FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid "
                    "WHERE c.relname = $1", name)
                if valid is False:   # попередня побудова обірвалась — індекс лишився недійсним
                    await conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}", timeout=VACUUM_TIMEOUT_S)
                if not valid:
                    log.info("Будую індекс %s — запис не зупиняється", name)
                    start = time.monotonic()
                    # Не timeout=None: це означало б command_timeout пулу (120 с) — побудову скасувало б посередині
                    await conn.execute(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} {definition}",
                                       timeout=VACUUM_TIMEOUT_S)
                    log.info("Індекс %s готовий за %.0f с", name, time.monotonic() - start)
            self._ready_indexes.add(name)

    async def storage_bytes(self) -> Optional[int]:
        if not self._is_pg:
            return None
        pool = await self._pg()
        async with pool.acquire() as conn:
            if self._is_citus is None:
                self._is_citus = bool(await conn.fetchval(
                    "SELECT count(*) FROM pg_extension WHERE extname = 'citus'"))
            # citus_total_relation_size — сума розмірів усіх шардів (дані + індекси + TOAST) на всіх вузлах
            fn = "citus_total_relation_size" if self._is_citus else "pg_total_relation_size"
            return int(await conn.fetchval(f"SELECT {fn}('missions') + {fn}('mission_crew')", timeout=15))

    async def vacuum(self, full: bool = False) -> None:
        if not self._is_pg:
            return
        pool = await self._pg()
        async with pool.acquire() as conn:
            # VACUUM не можна виконувати в транзакції — asyncpg виконує команду в autocommit.
            # Citus розсилає VACUUM на всі шарди.
            # Без ліміту часу: timeout=None в asyncpg означає «взяти command_timeout пулу» (120 с), а на
            # десятках ГБ VACUUM триває значно довше — його б скасувало посеред роботи
            await conn.execute("VACUUM (FULL, ANALYZE) missions" if full else "VACUUM (ANALYZE) missions",
                               timeout=VACUUM_TIMEOUT_S)

    # ---------- Точний підрахунок без зупинки запису ----------
    async def db_now(self) -> Optional[datetime]:
        """Поточний час за годинником координатора (той самий годинник, що заповнює created_at)."""
        if not self._is_pg:
            return None
        pool = await self._pg()
        async with pool.acquire() as conn:
            return await conn.fetchval("SELECT now()")

    async def count_created_before(self, moment: datetime) -> int:
        """count(*) лише рядків, вставлених до моменту: нові вставки під час підрахунку не враховуються,
        тож запис може тривати, поки (довго) рахується велика таблиця."""
        async with self._session() as s:
            stmt = select(func.count()).select_from(MissionRow).where(MissionRow.created_at <= moment)
            return int((await s.execute(stmt)).scalar_one())


    async def sample_ids(self, n: int) -> List[str]:
        """TABLESAMPLE SYSTEM читає лише випадкові сторінки таблиці (Citus — у кожному шарді), а не всю
        таблицю: ~1500 id з 190 млн рядків за ~0,1 с. Відсоток сторінок підлаштовується під розмір таблиці:
        замало рядків — більше сторінок; LIMIT досягнуто — наступного разу менше (інакше LIMIT брав би
        рядки з перших вибраних сторінок, і вибірка була б не випадковою)."""
        if not self._is_pg:
            async with self._session() as s:
                return list((await s.scalars(select(MissionRow.id).order_by(func.random()).limit(n))).all())
        async with self._session() as s:
            while True:
                ids = list((await s.scalars(text(
                    "SELECT id FROM missions TABLESAMPLE SYSTEM (:p) LIMIT :n"), {"p": self._sample_pct, "n": n})).all())
                if len(ids) >= n:
                    self._sample_pct = max(1e-4, self._sample_pct / 2)
                if len(ids) >= n // 4 or self._sample_pct >= 100:
                    return ids
                self._sample_pct = min(100.0, self._sample_pct * 10)   # таблиця менша, ніж думали


class SqlAstronautRepository(AstronautRepositoryPort):
    """Астронавти й їхні місії. Використовує engine основного сховища (ті самі з'єднання)."""

    def __init__(self, engine: AsyncEngine):
        self._session = async_sessionmaker(engine, expire_on_commit=False)

    async def list_all(self) -> List[AstronautDTO]:
        async with self._session() as s:
            return [r.to_dto() for r in (await s.scalars(select(AstronautRow).order_by(AstronautRow.name))).all()]

    async def get(self, astronaut_id: str) -> Optional[AstronautDTO]:
        async with self._session() as s:
            row = await s.get(AstronautRow, astronaut_id)
            return row.to_dto() if row else None

    async def missions_of(self, astronaut_id: str, limit: int, offset: int) -> AstronautMissionsPageDTO:
        # JOIN mission_crew ⋈ missions за колонками розподілу (mission_id = id): таблиці колоковані, тож
        # Citus виконує JOIN цілком на воркерах, кожен шард — локально, без пересилання рядків між вузлами.
        # У шарді: індекс ix_mission_crew_astronaut дає рядки астронавта вже за роком, тож ORDER BY + LIMIT
        # читає лише offset + limit рядків; координатор зливає відсортовані частини шардів
        page = (select(MissionRow, CrewRow.role)
                .join(CrewRow, CrewRow.mission_id == MissionRow.id)
                .where(CrewRow.astronaut_id == astronaut_id)
                .order_by(CrewRow.launch_year, CrewRow.mission_id)
                .offset(offset).limit(limit)
                .options(_WITH_CREW))
        total = select(func.count()).select_from(CrewRow).where(CrewRow.astronaut_id == astronaut_id)
        async with self._session() as s:
            rows = (await s.execute(page)).all()
            n = int((await s.execute(total)).scalar_one())
        return AstronautMissionsPageDTO(
            total=n, items=[AstronautMissionDTO(mission=m.to_dto(), role=role) for m, role in rows])

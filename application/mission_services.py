import asyncio
import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Awaitable, Callable, List, Optional, Tuple

from application.mission_ports import (
    GetRecommendationsUseCase, MissionCommandUseCase, MissionQueryUseCase,
    MissionRepositoryPort, MissionSearchPort, MissionSearchUseCase,
    RecentQueriesPort, RecommendationCachePort, SearchCachePort,
)
from application.links import mission_links
from application.search_normalization import active_filters, cache_key, normalize_query
from application.search_sync import SearchSync
from application.write_ledger import WriteLedger
from domain.dtos import RecommendationDTO
from domain.mission_dtos import (
    MissionCreateRequest, MissionDetailsDTO, MissionDTO, MissionFilter, MissionPageDTO, RecentQueryDTO,
    SearchHitDTO, SearchOverloadedError, SearchPageDTO, SearchResultDTO, StatsDTO,
)

log = logging.getLogger(__name__)


class MissionQueryService(MissionQueryUseCase):
    """Структуровані запити (фільтри, пагінація). Сторінка — з SQL (джерело істини); загальна кількість —
    з Elasticsearch: точний count(*) за фільтрами в Citus на 190 млн рядків триває 17–70 с, а ES рахує
    ту саму кількість за мілісекунди. Тож «mars 1990–1995» і «mars 1990–2000» показують різну кількість
    сторінок. Якщо ES недоступний — SQL-підрахунок до TOTAL_CAP («понад N»)."""

    TOTAL_CAP = 10_000
    # Підрахунок у ES зазвичай ~2 мс (перший раз для фільтра — до ~1 с). Якщо ES зайнятий, список не
    # чекає довше за це, а рахує в SQL з межею. Без кешу: після видалення чи вставки число має бути свіжим
    COUNT_TIMEOUT_S = 1.5
    # Скільки чекати БД, перш ніж брати дані з Elasticsearch. Вимкнений вузол відповідає помилкою одразу,
    # а «завислий» (мережа, диск) тримав би запит до citus.node_connection_timeout (30 с). Найповільніший
    # звичайний список (глибока сторінка з фільтром) — ~1 с, картка місії — мілісекунди
    LIST_TIMEOUT_S = 10.0
    ONE_TIMEOUT_S = 5.0

    def __init__(self, repository: MissionRepositoryPort, search: Optional[MissionSearchPort] = None,
                 details_from_index: Optional[Callable[[MissionDTO], MissionDetailsDTO]] = None):
        self._repo = repository
        self._search = search
        # Картка з документа індексу (довідники — у адаптері); без неї — лише поля самої місії
        self._details_from_index = details_from_index or (
            lambda m: MissionDetailsDTO(**m.model_dump(), source="index"))

    async def _from_index(self, mission_id: str, db_error: Exception) -> MissionDTO:
        """Шард із місією недоступний: вона є в Elasticsearch. Індекс теж недоступний — помилка БД."""
        if self._search is None:
            raise db_error
        log.warning("Місія %s: БД недоступна (%s) — читаємо з Elasticsearch", mission_id, type(db_error).__name__)
        try:
            m = await self._search.get_by_id(mission_id)
        except Exception:  # noqa: BLE001
            raise db_error from None
        if m is None:   # ще не проіндексована — «не знайдено» було б неправдою: БД просто недоступна
            raise db_error
        return m

    async def _index_count(self, flt: MissionFilter) -> Optional[int]:
        return await asyncio.wait_for(self._search.count_filtered(flt), self.COUNT_TIMEOUT_S)

    TEXT_TIMEOUT_S = 5.0     # спрощений пошук за текстом у БД: рідкісне слово — повний перебір, тому межа
    TEXT_MAX_WORDS = 8

    async def search_db(self, text: str, flt: MissionFilter) -> Tuple[MissionPageDTO, str]:
        """Пошук без Elasticsearch. Лише фільтри — той самий запит, що й список місій. З текстом — кожне
        слово як підрядок назви, звіту чи опису (без морфології, опечаток і ранжування)."""
        words = text.split()[:self.TEXT_MAX_WORDS]
        if not words:
            return await self.list_missions(flt), "Elasticsearch недоступний — пошук за фільтрами виконано в БД"
        simple = "спрощений пошук у БД: точний збіг частини слова в назві, звіті чи описі, без морфології й опечаток"
        try:
            items = await asyncio.wait_for(self._repo.find_by_text(words, flt, self.TEXT_TIMEOUT_S),
                                           self.TEXT_TIMEOUT_S + 2)
        except Exception as e:  # noqa: BLE001
            if not _is_timeout(e):
                raise
            log.info("Спрощений пошук «%s» у БД: за %.0f с збігів не знайдено", text, self.TEXT_TIMEOUT_S)
            return (MissionPageDTO(total=flt.offset, items=[], total_exact=True),
                    f"Elasticsearch недоступний — {simple}; за {self.TEXT_TIMEOUT_S:.0f} с збігів не знайдено "
                    f"(рідкісні слова шукаються довше)")
        more = len(items) == flt.limit
        return (MissionPageDTO(total=flt.offset + len(items) + (1 if more else 0), items=items,
                               total_exact=not more), f"Elasticsearch недоступний — {simple}")

    async def list_missions(self, flt: MissionFilter) -> MissionPageDTO:
        try:
            items = await asyncio.wait_for(self._repo.find_by_filters(flt), self.LIST_TIMEOUT_S)
        except Exception as db_error:  # noqa: BLE001 — зокрема TimeoutError: вузол завис, а не впав
            # Шард або координатор недоступний: Citus не відповість на запит до всіх шардів. В Elasticsearch
            # лежать усі місії — список з тими самими фільтрами й сортуванням береться звідти
            if self._search is None:
                raise
            log.warning("Список місій: БД недоступна (%s) — віддаємо з Elasticsearch", type(db_error).__name__)
            try:
                page = await self._search.search("", flt)
                exact = await self._index_count(flt)
            except Exception:  # noqa: BLE001 — і ES недоступний: повертаємо помилку БД
                raise db_error from None
            total = exact if exact is not None else page.total
            return MissionPageDTO(total=total, total_exact=exact is not None or page.total_exact,
                                  items=[h.mission for h in page.items], total_source="elasticsearch-fallback")
        # Не менше, ніж уже видно: ES може трохи відставати від БД (індексація ~1 с, або генератор пише
        # з вимкненим «Індексувати в Elasticsearch»), а сторінка, яку бачить користувач, точно існує
        seen = flt.offset + len(items) + (1 if len(items) == flt.limit else 0)
        if self._search is not None:
            try:
                n = await self._index_count(flt)
                if n is not None:
                    return MissionPageDTO(total=max(n, seen), items=items, total_source="elasticsearch")
            except Exception as e:  # noqa: BLE001 — ES недоступний: рахуємо в SQL з межею
                log.info("Кількість за фільтрами з Elasticsearch недоступна (%s) — рахуємо в SQL до %d",
                         type(e).__name__, self.TOTAL_CAP)
        cap = max(self.TOTAL_CAP, flt.offset + flt.limit)
        n = await self._repo.count_up_to(flt, cap + 1)
        return MissionPageDTO(total=max(min(n, cap), seen if n > cap else 0), total_exact=n <= cap,
                              items=items, total_source="sql")

    async def get_mission(self, mission_id: str) -> Optional[MissionDTO]:
        try:
            return await asyncio.wait_for(self._repo.find_by_id(mission_id), self.ONE_TIMEOUT_S)
        except Exception as db_error:  # noqa: BLE001
            return await self._from_index(mission_id, db_error)

    async def get_details(self, mission_id: str) -> Optional[MissionDetailsDTO]:
        try:
            details = await asyncio.wait_for(self._repo.find_details(mission_id), self.ONE_TIMEOUT_S)
        except Exception as db_error:  # noqa: BLE001
            details = self._details_from_index(await self._from_index(mission_id, db_error))
        if details is not None:
            details.links = mission_links(details)
        return details

    async def get_stats(self) -> StatsDTO:
        return StatsDTO(total_documents=await self._repo.count())


class BatchTiming:
    __slots__ = ("sql_ms", "es_ms")

    def __init__(self, sql_ms: float, es_ms: Optional[float]):
        self.sql_ms = sql_ms
        self.es_ms = es_ms


class MissionCommandService(MissionCommandUseCase):
    """Запис: спочатку SQL (джерело істини), потім індексація в Elasticsearch.
    Кожна вставка й видалення враховується в WriteLedger (див. application/write_ledger.py)."""

    def __init__(self, repository: MissionRepositoryPort, search: MissionSearchPort,
                 ledger: Optional[WriteLedger] = None, sync: Optional[SearchSync] = None):
        self._repo = repository
        self._search = search
        self.ledger = ledger or WriteLedger()
        self._sync = sync
        self.es_failures = 0
        # Черга запису (буфер генератора): туди йде ручне додавання, якщо БД або шард не приймає запис.
        # Задається в app.py, коли генератор працює; None — помилка БД повертається користувачу
        self.queue: Optional[Callable[[List[MissionDTO]], None]] = None

    async def submit_mission(self, request: MissionCreateRequest) -> Tuple[MissionDTO, bool]:
        """Ручне додавання. (місія, True) — БД зараз не приймає запис, місію поставлено в чергу: вона
        запишеться, коли вузол повернеться (як і рядки генератора), а пошук знаходить її вже зараз."""
        missions = [MissionDTO(id=str(uuid.uuid4()), **request.model_dump())]
        try:
            await self._store(missions)
            return missions[0], False
        except Exception:  # noqa: BLE001
            if self.queue is None:
                raise
        self.queue(missions)          # RuntimeError, якщо черга зупинена (плавна зупинка) → 503
        log.warning("Ручне додавання: БД не прийняла запис — %d місій у черзі запису", len(missions))
        await self._index(missions)
        return missions[0], True

    async def create_mission(self, request: MissionCreateRequest) -> MissionDTO:
        return (await self.create_missions([request]))[0]

    async def create_missions(self, requests: List[MissionCreateRequest]) -> List[MissionDTO]:
        missions = [MissionDTO(id=str(uuid.uuid4()), **r.model_dump()) for r in requests]
        if missions:
            await self._store(missions)
        return missions

    async def _store(self, missions: List[MissionDTO]) -> None:
        await self._repo.save_many(missions)
        self.ledger.add_inserted(len(missions))
        log.info("Додано місій: %d (%s%s)", len(missions), ", ".join(m.name for m in missions[:3]),
                 "…" if len(missions) > 3 else "")
        await self._index(missions)

    async def _index(self, missions: List[MissionDTO]) -> None:
        try:
            await self._search.index_many(missions)
        except Exception as e:  # noqa: BLE001 — SQL уже містить дані; індекс наздожене пізніше
            self._search_failed(e, [m.id for m in missions])

    def _search_failed(self, e: Exception, ids: Optional[List[str]] = None) -> None:
        """ids=None — невідомо, які саме рядки не оновились: індекс перебудується повністю."""
        self.es_failures += 1
        log.warning("Elasticsearch не прийняв зміни (%s) — доіндексуємо пізніше", type(e).__name__)
        if self._sync is not None:
            if ids is None:
                self._sync.mark_full()
            else:
                self._sync.mark(ids)

    # ---- Генератор навантаження ----
    async def index_only(self, missions: List[MissionDTO]) -> None:
        """Лише проіндексувати (рядки поки в missions_overflow, а не в основній таблиці)."""
        await self._index(missions)

    async def ingest(self, missions: List[MissionDTO], idempotent: bool = False,
                     index: bool = True, restored: bool = False) -> BatchTiming:
        """Масовий запис пачки. Помилка БД прокидається — генератор повторить пачку;
        помилка Elasticsearch не зупиняє запис (рядки доіндексуються пізніше).
        restored — пачка з буфера попереднього запуску: вона могла встигнути записатися до падіння,
        тож у лічильник рядків ідуть лише справді додані."""
        start = time.perf_counter()
        added = await self._repo.insert_bulk(missions, idempotent=idempotent)
        sql_ms = (time.perf_counter() - start) * 1000
        self.ledger.add_inserted(added if restored else len(missions))
        es_ms = None
        if index:
            start = time.perf_counter()
            await self._index(missions)
            es_ms = (time.perf_counter() - start) * 1000
        return BatchTiming(sql_ms, es_ms)

    async def update_status(self, ids: List[str], status: str, index: bool = True) -> int:
        n = await self._repo.update_status(ids, status)
        if index and n:
            try:
                await self._search.update_status(ids, status)
            except Exception as e:  # noqa: BLE001
                self._search_failed(e, ids)
        return n

    async def update_status_by_filter(self, flt: MissionFilter, status: str, index: bool = True) -> int:
        n = await self._repo.update_status_by_filter(flt, status)
        if index and n:
            try:
                await self._search.update_status_by_filter(flt, status)
            except Exception as e:  # noqa: BLE001
                self._search_failed(e)
        return n

    async def delete_ids(self, ids: List[str], index: bool = True) -> int:
        n = await self._repo.delete_ids(ids)
        self.ledger.add_deleted(n)
        if index and n:
            try:
                await self._search.delete_ids(ids)
            except Exception as e:  # noqa: BLE001
                self._search_failed(e, ids)
        return n


class MissionSearchService(MissionSearchUseCase):
    """Cache-aside (п. 15): Redis search:<hash> -> (промах) -> Elasticsearch -> Redis з TTL.
    Кожен запит також потрапляє в список останніх запитів (LPUSH + LTRIM)."""

    # Обмеження одночасних запитів до Elasticsearch (bulkhead). Без нього під навантаженням повільні
    # пошуки накопичувались: ES-черга росла, чекали всі (і підрахунок для списку місій), а відповіді
    # затягувались до хвилин. Тепер понад MAX_CONCURRENT пошуків чекають місця щонайбільше QUEUE_WAIT_S,
    # далі — одразу 503 «перевантажено». Запити з кешу Redis обмеження не стосується
    MAX_CONCURRENT = 16
    QUEUE_WAIT_S = 1.0

    def __init__(self, search: MissionSearchPort, cache: SearchCachePort,
                 recent: RecentQueriesPort, ttl_seconds: int = 300, keep_recent: int = 20,
                 max_concurrent: Optional[int] = None,
                 db_fallback: Optional[Callable[[str, MissionFilter],
                                                Awaitable[Tuple[MissionPageDTO, str]]]] = None):
        self._search = search
        # Elasticsearch недоступний — пошук у БД (MissionQueryService.search_db): фільтри — як список місій,
        # текст — спрощено (підрядок). Повертає сторінку і пояснення для користувача
        self._db_fallback = db_fallback
        self._cache = cache
        self._recent = recent
        self._ttl = ttl_seconds
        self._keep = keep_recent
        self._slots = asyncio.Semaphore(max_concurrent or self.MAX_CONCURRENT)
        self.rejected = 0

    async def _search_limited(self, text: str, flt: MissionFilter) -> SearchPageDTO:
        try:
            await asyncio.wait_for(self._slots.acquire(), self.QUEUE_WAIT_S)
        except asyncio.TimeoutError:
            self.rejected += 1
            log.warning("Пошук «%s» відхилено: уже %d запитів до Elasticsearch (усього відхилено %d)",
                        text, self.MAX_CONCURRENT, self.rejected)
            raise SearchOverloadedError(f"одночасно виконується {self.MAX_CONCURRENT} пошуків") from None
        try:
            return await self._search.search(text, flt)
        finally:
            self._slots.release()

    async def search(self, text: str, flt: MissionFilter) -> SearchResultDTO:
        started = time.perf_counter()
        key = cache_key(text, flt)
        if log.isEnabledFor(logging.DEBUG):
            log.debug("Пошук «%s»: нормалізовано до %s → %s", text, normalize_query(text, flt), key)
        page: Optional[SearchPageDTO] = None
        cache_available = True
        try:
            page = await self._cache.get(key)
        except Exception:
            cache_available = False
            log.warning("Redis недоступний, шукаємо без кешу", exc_info=True)
        status = "HIT" if page is not None else "MISS"
        source, note = "index", ""
        if page is None:
            try:
                page = await self._search_limited(text, flt)
            except SearchOverloadedError:
                raise
            except Exception as es_error:  # noqa: BLE001
                if self._db_fallback is None:
                    raise
                log.warning("Elasticsearch недоступний (%s) — пошук «%s» виконуємо в БД",
                            type(es_error).__name__, text.strip())
                try:
                    db_page, note = await self._db_fallback(text, flt)
                except Exception:  # noqa: BLE001 — і БД недоступна: повертаємо помилку пошуку
                    raise es_error from None
                page = SearchPageDTO(total=db_page.total, total_exact=db_page.total_exact,
                                     items=[SearchHitDTO(mission=m) for m in db_page.items])
                source = "db"
            else:
                try:
                    await self._cache.put(key, page, self._ttl)
                except Exception:
                    cache_available = False
                    log.warning("Не вдалося записати результат пошуку в Redis", exc_info=True)
        took_ms = round((time.perf_counter() - started) * 1000, 2)

        entry = RecentQueryDTO(query=text.strip(), filters=active_filters(flt), total=page.total,
                               total_exact=page.total_exact,
                               status="Знайдено" if page.total else "Пусто", cache=status,
                               at=datetime.now(timezone.utc).isoformat(timespec="seconds"))
        log.info("Пошук «%s»%s → %s (%d), кеш %s, %.1f мс", entry.query,
                 f" {entry.filters}" if entry.filters else "", entry.status, page.total, status, took_ms)
        try:
            await self._recent.push(entry, self._keep)
        except Exception:
            log.warning("Не вдалося оновити список останніх запитів", exc_info=True)

        return SearchResultDTO(query=text, total=page.total, total_exact=page.total_exact, items=page.items,
                               cache=status, took_ms=took_ms, source=source, cache_available=cache_available,
                               note=note)

    async def recent(self, limit: int = 20) -> List[RecentQueryDTO]:
        try:
            return await self._recent.list(limit)
        except Exception:
            log.warning("Redis недоступний, список останніх запитів порожній", exc_info=True)
            return []


def _is_timeout(e: BaseException) -> bool:
    """Тайм-аут запиту: asyncio або statement_timeout PostgreSQL (asyncpg QueryCanceledError)."""
    if isinstance(e, asyncio.TimeoutError):
        return True
    text = f"{type(e).__name__} {e}".lower()
    return "statement timeout" in text or "querycanceled" in text or "canceling statement" in text


def _similarity_reason(src: MissionDTO, other: MissionDTO) -> str:
    reasons = []
    if src.celestial_body_id.lower() == other.celestial_body_id.lower():
        reasons.append(f"те саме тіло: {other.celestial_body_id}")
    if src.type.lower() == other.type.lower():
        reasons.append(f"той самий тип: {other.type}")
    if src.agency_id.lower() == other.agency_id.lower():
        reasons.append(f"те саме агентство: {other.agency_id}")
    return ", ".join(reasons) or "схожий опис"


class RecommendationService(GetRecommendationsUseCase):
    """Cache-aside: Redis -> (промах) -> Elasticsearch more_like_this -> Redis."""

    def __init__(self, repository: MissionRepositoryPort, search: MissionSearchPort,
                 cache: RecommendationCachePort):
        self._repo = repository
        self._search = search
        self._cache = cache

    async def recommend(self, mission_id: str, limit: int = 5) -> List[RecommendationDTO]:
        cached = await self._safe_cache_get(mission_id)
        if cached is not None and len(cached) >= limit:
            return cached[:limit]

        try:
            mission = await asyncio.wait_for(self._repo.find_by_id(mission_id), MissionQueryService.ONE_TIMEOUT_S)
        except Exception as db_error:  # noqa: BLE001
            # Шард із місією недоступний: схожі шукає Elasticsearch, а саму місію він теж має
            log.warning("Рекомендації для %s: БД недоступна (%s) — місія з Elasticsearch",
                        mission_id, type(db_error).__name__)
            mission = await self._search.get_by_id(mission_id)
            if mission is None:
                raise db_error
        if mission is None:
            raise KeyError(mission_id)
        similar = await self._search.find_similar(mission, limit)
        items = [RecommendationDTO(mission_id=m.id, name=m.name,
                                   similarity_reason=_similarity_reason(mission, m))
                 for m in similar]
        await self._safe_cache_put(mission_id, items)
        return items

    async def _safe_cache_get(self, mission_id: str) -> Optional[List[RecommendationDTO]]:
        try:
            return await self._cache.get(mission_id)
        except Exception:
            log.warning("Redis недоступний, читаємо без кешу", exc_info=True)
            return None

    async def _safe_cache_put(self, mission_id: str, items: List[RecommendationDTO]) -> None:
        try:
            await self._cache.put(mission_id, items)
        except Exception:
            log.warning("Не вдалося записати рекомендації в Redis", exc_info=True)

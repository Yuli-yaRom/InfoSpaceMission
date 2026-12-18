"""Composition root: тут адаптери під'єднуються до портів.

Сховища вибираються змінними оточення (див. docker-compose.yml):
  DATABASE_URL   -> PostgreSQL / координатор Citus (основне сховище)   інакше — у пам'яті
  CITUS_WORKERS  -> "host:port,..." воркерів Citus (п. 13–14)          інакше — імітація кластера
  ES_URL         -> Elasticsearch (пошук, схожі місії)                 інакше — у пам'яті
  REDIS_URL      -> Redis (кеш пошуку й рекомендацій, останні запити)  інакше — у пам'яті
  CITUS_SINGLE_NODE=1 -> Citus без воркерів: шарди на координаторі (порівняння «1 вузол vs 3»)
  TOPOLOGY_NAME  -> підпис топології в результатах замірів (напр. "3 воркери")
  BENCHMARK_FILE -> файл результатів замірів (спільний для всіх топологій)  інакше — у пам'яті
  SPOOL_DIR      -> тека для стану, що переживає падіння застосунку: копія буфера генератора і черга
                    доіндексації (docs/resilience.md)                  інакше — лише в пам'яті
  GENERATOR_RATE, GENERATOR_BUFFER -> початкова швидкість генератора і розмір буфера (рядків)
  LOG_CONFIG, LOG_LEVEL -> файл налаштувань логів (типово config/logging.yaml) і рівень модулів застосунку
  READER_RATE -> початкова швидкість фонового читання з БД (читань/с, типово 0 — вимкнено)
"""
import asyncio
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Callable, List, Optional

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from adapters.inbound.load_shedding import ReadBulkhead
from adapters.inbound.rest_api import (
    AstronautRestController, BenchmarkRestController, BreakerRestController, DataAdminRestController,
    GeneratorControlRestController,
    MetricsRestController, MissionQueryRestController, MissionRestController,
    MissionSearchRestController, ResilienceRestController, SearchSyncRestController, ShadowReadRestController,
    ShardingRestController,
)
from adapters.outbound.benchmark_store import make_store
from adapters.outbound.fake_generator import FakeGeneratorAdapter
from adapters.outbound.in_memory_mission_repository import (
    InMemoryAstronautRepository, InMemoryAstronautSearch, InMemoryMissionRepository, InMemoryMissionSearch,
    InMemoryRecentQueries, InMemoryRecommendationCache, InMemorySearchCache,
)
from adapters.outbound.reference_data import details_from_reference
from adapters.outbound.seed_data import seed_missions
from adapters.outbound.state_files import (
    FileBufferJournal, FileOverflowSpill, FileSearchBacklog, InMemorySearchBacklog,
)
from application.astronaut_service import AstronautService
from application.benchmark_service import BenchmarkService
from application.circuit_breaker import BreakerRegistry, CircuitBreaker, Guarded
from application.data_admin_service import DataAdminService
from application.load_metrics import MetricsRecorder
from application.mapreduce_service import MapReduceService, ShardingService
from application.mission_ports import ClusterHealthPort, WriteRouterPort
from application.mission_services import (
    MissionCommandService, MissionQueryService, MissionSearchService, RecommendationService,
)
from application.resilience_service import ResilienceService
from application.search_sync import SearchSync
from application.seed_service import ensure_seed_missions
from application.shadow_reader import ShadowReader
from application.write_ledger import WriteLedger
from domain.mission_dtos import GeneratorSettingsDTO, ShadowReadSettingsDTO

# Рівні й обробники логів задає config/logging.yaml (застосовується під час запуску, див. кінець файлу)
log = logging.getLogger("app")

SEARCH_CACHE_TTL = int(os.getenv("SEARCH_CACHE_TTL", "300"))
# Запобіжники: після стількох помилок підряд залежність вважається недоступною на BREAKER_OPEN_S секунд
BREAKER_FAILURES = int(os.getenv("BREAKER_FAILURES", "3"))
BREAKER_OPEN_S = float(os.getenv("BREAKER_OPEN_S", "15"))
# Плавна зупинка: скільки секунд дописувати буфер генератора після SIGTERM (stop_grace_period у
# docker-compose має бути більшим, інакше Docker завершить процес примусово)
GRACEFUL_TIMEOUT_S = float(os.getenv("GRACEFUL_TIMEOUT_S", "20"))


async def _retry(name: str, fn: Callable, attempts: int = 30, delay: float = 2.0):
    """Контейнери БД стартують довше за застосунок — чекаємо їх готовності."""
    for i in range(1, attempts + 1):
        try:
            return await fn()
        except Exception as e:  # noqa: BLE001
            if i == attempts:
                raise
            log.info("%s ще не готовий (%s), спроба %d/%d", name, type(e).__name__, i, attempts)
            await asyncio.sleep(delay)


def create_app(run_generator: bool = True, database_url: Optional[str] = None,
               es_url: Optional[str] = None, redis_url: Optional[str] = None,
               citus_workers: Optional[str] = None, benchmark_file: Optional[str] = None,
               spool_dir: Optional[str] = None) -> FastAPI:
    database_url = database_url or os.getenv("DATABASE_URL")
    es_url = es_url or os.getenv("ES_URL")
    redis_url = redis_url or os.getenv("REDIS_URL")
    citus_workers = citus_workers or os.getenv("CITUS_WORKERS")
    single_node = os.getenv("CITUS_SINGLE_NODE", "") in ("1", "true", "yes")
    benchmark_file = benchmark_file if benchmark_file is not None else os.getenv("BENCHMARK_FILE", "")

    spool_dir = spool_dir if spool_dir is not None else os.getenv("SPOOL_DIR", "")

    startup: List[Callable] = []
    shutdown: List[Callable] = []

    # ---- Основне сховище (+ шардінг) ----
    if database_url:
        from adapters.outbound.sql_mission_repository import SqlAstronautRepository, SqlMissionRepository
        repo = SqlMissionRepository(database_url)
        astronaut_repo = SqlAstronautRepository(repo.engine)
        startup.append(lambda: _retry("SQL", repo.init_schema))
        shutdown.append(repo.close)
    else:
        repo = InMemoryMissionRepository()
        astronaut_repo = InMemoryAstronautRepository(repo)

    topology = "у пам'яті (імітація 3 вузлів)"
    staging = None   # «Перерозподілити на інші вузли»: missions_overflow на воркерах
    if database_url and (citus_workers or single_node):
        from adapters.outbound.citus_cluster import PgConn, parse_workers, setup_citus
        from adapters.outbound.citus_sharding_adapter import CitusShardAdapter
        coord = PgConn.from_sqlalchemy_url(database_url)
        workers = [] if single_node else parse_workers(citus_workers or "")
        topology = "1 вузол" if not workers else f"{len(workers)} воркери"
        coord_host = os.getenv("CITUS_COORDINATOR_HOST", coord.host)
        startup.append(lambda: _retry("Citus", lambda: setup_citus(coord, coord_host, workers)))
        shards = CitusShardAdapter(coord)
        if len(workers) > 1:
            from adapters.outbound.overflow_staging import CitusOverflowStaging
            staging = CitusOverflowStaging(workers, coord.user, coord.password, coord.database)
        shutdown.append(shards.close)
    elif isinstance(repo, InMemoryMissionRepository):
        from adapters.outbound.in_memory_shards import InMemoryShardCluster
        from adapters.outbound.overflow_staging import staging_for
        shards = InMemoryShardCluster(repo)
        staging = staging_for(shards)
    else:
        shards = None  # PostgreSQL без Citus: сторінка шардінгу недоступна
        topology = "PostgreSQL без Citus"
    topology = os.getenv("TOPOLOGY_NAME") or topology
    health = shards if isinstance(shards, ClusterHealthPort) else None

    # ---- Пошук ----
    if es_url:
        from adapters.outbound.elasticsearch_adapter import (
            ElasticsearchAstronautSearchAdapter, ElasticsearchMissionSearchAdapter,
        )
        search = ElasticsearchMissionSearchAdapter(es_url)
        astronaut_search = ElasticsearchAstronautSearchAdapter(search.client)

        async def init_search() -> None:
            try:
                await _retry("Elasticsearch", search.init_index, attempts=10)
            except Exception as e:  # noqa: BLE001 — без пошуку система корисна, тож стартуємо
                log.warning("Elasticsearch недоступний (%s) — стартуємо без пошуку, індекс наздожене пізніше",
                            type(e).__name__)

        startup.append(init_search)
        shutdown.append(search.close)
    else:
        search = InMemoryMissionSearch()
        astronaut_search = InMemoryAstronautSearch()

    # ---- Кеш ----
    if redis_url:
        from adapters.outbound.redis_adapter import (
            RedisRecentQueriesAdapter, RedisRecommendationCacheAdapter, RedisSearchCacheAdapter,
            make_client,
        )
        redis_client = make_client(redis_url)
        rec_cache = RedisRecommendationCacheAdapter(client=redis_client)
        search_cache = RedisSearchCacheAdapter(redis_client)
        recent = RedisRecentQueriesAdapter(redis_client)
        shutdown.append(rec_cache.close)
    else:
        rec_cache = InMemoryRecommendationCache()
        search_cache = InMemorySearchCache()
        recent = InMemoryRecentQueries()

    # ---- Запобіжники (circuit breaker): один на кожну залежність, спільний для всіх її адаптерів ----
    breakers = BreakerRegistry()
    es_breaker = breakers.add(CircuitBreaker("Elasticsearch", BREAKER_FAILURES, BREAKER_OPEN_S))
    redis_breaker = breakers.add(CircuitBreaker("Redis", BREAKER_FAILURES, BREAKER_OPEN_S))
    search = Guarded(search, es_breaker, bypass=("close", "init_index", "client"))
    astronaut_search = Guarded(astronaut_search, es_breaker)
    rec_cache = Guarded(rec_cache, redis_breaker)
    search_cache = Guarded(search_cache, redis_breaker)
    recent = Guarded(recent, redis_breaker)

    ledger = WriteLedger()
    sync = SearchSync(repo, search, FileSearchBacklog(f"{spool_dir}/search_backlog.txt") if spool_dir
                      else InMemorySearchBacklog())
    commands = MissionCommandService(repo, search, ledger, sync)
    generator = FakeGeneratorAdapter(
        commands, GeneratorSettingsDTO(docs_per_second=int(os.getenv("GENERATOR_RATE", "100"))),
        buffer_limit=int(os.getenv("GENERATOR_BUFFER", "100000")),
        journal=FileBufferJournal(f"{spool_dir}/buffer") if spool_dir else None,
        # Запис по вузлах: відмова одного воркера не зупиняє запис на інші (без Citus — пачка цілком)
        router=shards if isinstance(shards, WriteRouterPort) else None,
        # Дії адміністратора при переповненні черги вузла
        spill=FileOverflowSpill(f"{spool_dir}/overflow") if spool_dir else None, staging=staging)
    commands.queue = generator.accept   # ручне додавання, яке БД не прийняла, — у ту саму чергу запису
    recorder = MetricsRecorder(repo, generator, ledger)
    resilience = ResilienceService(repo, ledger, generator, health, shards)
    generator.on_event = resilience.log_event
    es_breaker.on_event = redis_breaker.on_event = resilience.log_event
    sync.on_event = resilience.log_event
    benchmarks = BenchmarkService(generator, recorder, ledger, make_store(benchmark_file), health, topology)
    admin = DataAdminService(repo, search, search_cache, rec_cache, ledger, generator, sync)

    astronauts = AstronautService(astronaut_repo, astronaut_search)
    reader_settings = ShadowReadSettingsDTO(reads_per_second=int(os.getenv("READER_RATE", "0")))
    if database_url:
        # Окремий процес ОС зі своїми з'єднаннями (до 15) і своїм ядром: фонове читання не гальмує
        # запис і відповіді API (adapters/outbound/reader_process.py)
        from adapters.outbound.reader_process import ShadowReaderProcess
        reader = ShadowReaderProcess(database_url, reader_settings)
    else:
        reader = ShadowReader(repo, astronaut_repo, reader_settings)

    async def seed_if_empty() -> bool:
        """Реальні місії з екіпажами, яких ще немає в БД. False — БД зараз недоступна (напр. воркер)."""
        try:
            seeds = seed_missions()
            if await ensure_seed_missions(repo, commands, seeds) == len(seeds):
                sync.check_empty = False   # щойно проіндексовано; Elasticsearch покаже це за ~1 с
        except Exception as e:  # noqa: BLE001
            log.warning("Дані поки недоступні (%s) — застосунок працює, спробуємо ще раз", type(e).__name__)
            return False
        try:
            await astronauts.sync_index()
        except Exception as e:  # noqa: BLE001 — без індексу біографій працює все, крім пошуку астронавтів
            log.warning("Біографії астронавтів не проіндексовано (%s)", type(e).__name__)
        return True

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        for step in startup:
            await step()
        seeded = await seed_if_empty()

        async def initial_count() -> None:
            # Точна кількість рядків — база для лічильника (application/write_ledger.py). На великій
            # таблиці count(*) триває хвилини, тож рахуємо у фоні: застосунок і генератор уже працюють,
            # а шапка показує «рахується…», доки не з'явиться точне число
            ready = seeded
            while True:
                try:
                    ready = ready or await seed_if_empty()
                    if ready:
                        await recorder.recount()
                        return
                except Exception as e:  # noqa: BLE001
                    log.warning("Початковий count(*) не вдався (%s) — повторимо за 10 с", e)
                await asyncio.sleep(10)

        async def background_indexes() -> None:
            # Індекси для швидкості за БД і сторінок списку місій; будуються у фоні, запис не зупиняється
            while True:
                try:
                    await repo.ensure_background_indexes()
                    return
                except Exception as e:  # noqa: BLE001
                    log.warning("Індекси не побудовано (%s) — повторимо за 60 с", e)
                await asyncio.sleep(60)

        tasks = [asyncio.create_task(recorder.run()), asyncio.create_task(resilience.run()),
                 asyncio.create_task(background_indexes()),
                 asyncio.create_task(initial_count()), asyncio.create_task(sync.run()),
                 asyncio.create_task(reader.run())]
        if run_generator:
            tasks.append(asyncio.create_task(generator.run()))
        yield
        # Плавна зупинка: спершу генератор дописує буфер (решта лишається на диску), потім усе інше
        await benchmarks.stop()
        resilience.log_event("info", f"Зупинка застосунку: дописуємо буфер (не довше {GRACEFUL_TIMEOUT_S:.0f} с)")
        try:
            await generator.shutdown(GRACEFUL_TIMEOUT_S)
        except Exception as e:  # noqa: BLE001 — зупинка не має зриватись; буфер лишається на диску
            log.warning("Плавна зупинка генератора не вдалася: %s", e)
        for t in tasks:
            t.cancel()
        await asyncio.wait(tasks, timeout=5)
        for step in shutdown:
            await step()

    app = FastAPI(title="InfoSpaceMission", lifespan=lifespan)
    query_service = MissionQueryService(repo, search, details_from_index=details_from_reference)
    search_service = MissionSearchService(search, search_cache, recent, ttl_seconds=SEARCH_CACHE_TTL,
                                          filter_fallback=query_service.list_missions)
    app.include_router(MissionSearchRestController(
        search_service, RecommendationService(repo, search, rec_cache)).router)
    # Backpressure для читання: понад READ_MAX_CONCURRENT читань з БД — одразу 503, а не черга без меж
    app.add_middleware(ReadBulkhead, limit=int(os.getenv("READ_MAX_CONCURRENT", "12")), registry=app.state)

    from logging_setup import attach_memory_logs
    memory_logs = attach_memory_logs()

    @app.get("/api/logs")
    async def logs(level: str = "INFO", after: int = 0, limit: int = 200, q: str = "") -> dict:
        """Справжні рядки логу застосунку (ті самі, що в logs/app.log), найновіші першими.
        level — мінімальний рівень (DEBUG | INFO | WARNING | ERROR), after — лише новіші за seq, q — пошук у тексті."""
        return {"items": memory_logs.query(level, after, max(1, min(limit, 1000)), q), "last": memory_logs.seq}

    @app.get("/api/load-shedding")
    async def load_shedding() -> dict:
        """Скільки запитів прийнято й відхилено обмежувачами: доказ, що система відмовляє швидко, а не висне."""
        db = getattr(app.state, "read_bulkhead", None)
        return {"db_reads": db.snapshot() if db else None,
                "search": {"limit": search_service.MAX_CONCURRENT, "wait_s": search_service.QUEUE_WAIT_S,
                           "rejected": search_service.rejected}}
    if shards is not None:
        app.include_router(ShardingRestController(ShardingService(shards), MapReduceService(shards)).router)
    app.include_router(SearchSyncRestController(sync).router)
    app.include_router(MissionQueryRestController(query_service).router)
    app.include_router(AstronautRestController(astronauts).router)
    app.include_router(MissionRestController(commands).router)
    app.include_router(GeneratorControlRestController(generator, locked=benchmarks.is_running).router)
    app.include_router(MetricsRestController(recorder).router)
    app.include_router(ShadowReadRestController(reader).router)
    app.include_router(BenchmarkRestController(benchmarks).router)
    app.include_router(DataAdminRestController(admin).router)
    app.include_router(ResilienceRestController(resilience).router)
    app.include_router(BreakerRestController(breakers).router)
    app.state.generator, app.state.recorder, app.state.ledger = generator, recorder, ledger
    app.state.resilience, app.state.benchmarks, app.state.shards = resilience, benchmarks, shards
    app.state.topology = topology
    app.state.reader = reader
    app.state.breakers = breakers
    # Статика останньою, щоб не перекривала /api
    app.mount("/", StaticFiles(directory=Path(__file__).parent / "static", html=True), name="static")
    return app


app = create_app()

if __name__ == "__main__":
    import uvicorn

    from logging_setup import configure_logging

    configure_logging()
    # log_config=None: uvicorn не перезаписує наші налаштування, його логи йдуть через ті самі обробники
    # timeout_graceful_shutdown: після SIGTERM не чекати відкритих HTTP-з'єднань довше 5 с — далі плавна
    # зупинка генератора (GRACEFUL_TIMEOUT_S) і закриття пулів
    uvicorn.run("app:app", host="0.0.0.0", port=8000, log_config=None, timeout_graceful_shutdown=5)

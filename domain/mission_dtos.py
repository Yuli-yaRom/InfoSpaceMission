"""DTO для п. 12 (UI + повний потік), п. 13–15 (шардінг, map-reduce, пошук).
Схема тимчасова: фінальні поля затверджуються на командній зустрічі.
"""
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, Field, field_validator


class CrewAssignmentDTO(BaseModel):
    """Участь астронавта в місії: (Астронавт)-[:БРАВ_УЧАСТЬ_У {роль}]->(Місія)."""
    astronaut_id: str
    role: str = "член екіпажу"   # командир, пілот командного модуля…


class MissionCreateRequest(BaseModel):
    name: str = Field(min_length=1)
    type: str  # напр. ROVER, ORBITER, CREWED
    status: str = "PLANNED"
    agency_id: str
    celestial_body_id: str  # напр. mars
    launch_year: int = Field(ge=1950, le=2100)
    description: str = ""
    report: str = ""  # англомовний звіт місії -> Elasticsearch (analyzer: english)
    # Екіпаж (таблиця mission_crew). Пишеться разом із місією в одній транзакції; при читанні
    # заповнюється з БД або з пошукового індексу. Порожній — екіпажу немає (автоматичні апарати)
    crew: List[CrewAssignmentDTO] = Field(default_factory=list)

    # Канонічний регістр: тип і статус — великими, тіло — малими (як у довідниках). Фільтри SQL
    # порівнюють колонку з канонічним значенням напряму, без lower(колонка), — так працюють індекси
    @field_validator("type", "status")
    @classmethod
    def _upper(cls, v: str) -> str:
        return v.strip().upper()

    @field_validator("celestial_body_id")
    @classmethod
    def _lower(cls, v: str) -> str:
        return v.strip().lower()


class MissionDTO(MissionCreateRequest):
    id: str


class AgencyDTO(BaseModel):
    id: str        # як у MissionDTO.agency_id
    name: str
    country: str


class CelestialBodyDTO(BaseModel):
    id: str        # як у MissionDTO.celestial_body_id
    name: str
    kind: str      # планета, супутник…


class LinkDTO(BaseModel):
    kind: str      # broadcast | model3d | profile
    label: str
    url: str


class AstronautDTO(BaseModel):
    id: str
    name: str             # українською, для UI
    name_en: str          # для пошуку й посилань
    country: str
    agency_id: str
    birth_year: Optional[int] = None
    bio: str = ""         # англійською -> Elasticsearch (analyzer: english)
    links: List[LinkDTO] = []


class CrewMemberDTO(BaseModel):
    astronaut: AstronautDTO
    role: str


class MissionDetailsDTO(MissionDTO):
    """Місія разом із записами довідників (None — у довіднику такого id немає), екіпажем і посиланнями."""
    agency: Optional[AgencyDTO] = None
    celestial_body: Optional[CelestialBodyDTO] = None
    crew_members: List[CrewMemberDTO] = []
    links: List[LinkDTO] = []
    # "index" — шард із місією недоступний, картку зібрано з Elasticsearch і довідників
    source: Literal["db", "index"] = "db"


class AstronautMissionDTO(BaseModel):
    mission: MissionDTO
    role: str


class AstronautMissionsPageDTO(BaseModel):
    total: int
    items: List[AstronautMissionDTO]


class AstronautProfileDTO(AstronautDTO):
    """Профіль: біографія + місії астронавта (сторінка, від найранішої)."""
    missions: AstronautMissionsPageDTO


class AstronautHitDTO(BaseModel):
    astronaut: AstronautDTO
    highlights: Dict[str, List[str]] = {}


class AstronautSearchResultDTO(BaseModel):
    total: int
    items: List[AstronautHitDTO]


class SearchOverloadedError(Exception):
    """Одночасних пошукових запитів уже стільки, скільки витримує Elasticsearch: новий відхиляється одразу,
    а не стає в чергу, що росте без меж (backpressure для читання)."""


class MissionFilter(BaseModel):
    body: Optional[str] = None
    type: Optional[str] = None
    status: Optional[str] = None
    year_from: Optional[int] = None
    year_to: Optional[int] = None
    limit: int = Field(default=10, ge=1, le=100)
    offset: int = Field(default=0, ge=0)
    # Напрям сортування за роком запуску: desc — від новіших (за замовчуванням), asc — від старіших
    order: Literal["desc", "asc"] = "desc"


class MissionPageDTO(BaseModel):
    total: int
    items: List[MissionDTO]
    total_exact: bool = True   # False — total лише нижня межа («понад N»), див. MissionQueryService
    total_source: str = "sql"  # "elasticsearch" (кількість з ES) | "sql" | "elasticsearch-fallback" (БД недоступна:
    #                            і рядки, і кількість — з ES)


class StatsDTO(BaseModel):
    total_documents: int
    # Лічильник застосунку: точний підрахунок на старті (або після «Перерахувати»)
    # + усі вставки й видалення, що пройшли через застосунок. Без count(*) щосекунди,
    # бо на десятках ГБ він сам навантажував би кластер під час заміру
    counted_at: Optional[str] = None   # None — точний підрахунок ще не завершився
    counting: bool = False             # зараз іде count(*) (на великій таблиці — хвилини)
    insert_rate: float = 0.0      # рядків/с за останнє вікно вимірювання
    pending: int = 0              # рядки в буфері генератора, ще не записані в БД
    db_size_bytes: Optional[int] = None
    generator_state: str = "paused"
    # Від старту застосунку: скільки рядків згенерувало джерело (генератор) і скільки з них БД підтвердила
    generated_total: int = 0
    saved_total: int = 0
    generated_rate: float = 0.0
    # Швидкість, виміряна самою БД: count(*) за created_at у вікні DB_RATE_WINDOW с, що закінчилось
    # DB_RATE_LAG с тому (пачка отримує час на початку транзакції, а видно її після коміту).
    # app_rate_same_window — лічильник застосунку за те саме вікно, для порівняння
    db_insert_rate: Optional[float] = None
    app_rate_same_window: Optional[float] = None
    db_rate_window_s: float = 10.0
    db_rate_lag_s: float = 5.0


class GeneratorSettingsDTO(BaseModel):
    """Налаштування генератора навантаження (вкладка «Навантаження»).
    docs_per_second = 0 — пауза; max_speed — писати так швидко, як встигає БД (ліміт ігнорується)."""
    docs_per_second: int = Field(default=100, ge=0, le=200_000)
    max_speed: bool = False
    batch_size: int = Field(default=1000, ge=10, le=50_000)
    writers: int = Field(default=4, ge=1, le=32)          # паралельних з'єднань на запис
    index_search: bool = True                            # індексувати в Elasticsearch синхронно
    # Бонус: модифікації під навантаженням (заповільнюють запис)
    updates_per_second: int = Field(default=0, ge=0, le=50_000)
    deletes_per_second: int = Field(default=0, ge=0, le=50_000)
    bulk_update_every_s: int = Field(default=0, ge=0, le=3600)  # 0 — вимкнено
    # Що робити, коли черга заповнилась (буфер у пам'яті повний, бо вузол не приймає запис):
    #   alert — лише сповістити адміністратора й пригальмувати джерело (backpressure), рішення за ним;
    #   disk — автоматично вивантажити чергу вузла на диск; redistribute — на інші вузли (missions_overflow)
    overflow_policy: Literal["alert", "disk", "redistribute"] = "alert"


class GeneratorSettingsPatch(BaseModel):
    docs_per_second: Optional[int] = Field(default=None, ge=0, le=200_000)
    max_speed: Optional[bool] = None
    batch_size: Optional[int] = Field(default=None, ge=10, le=50_000)
    writers: Optional[int] = Field(default=None, ge=1, le=32)
    index_search: Optional[bool] = None
    updates_per_second: Optional[int] = Field(default=None, ge=0, le=50_000)
    deletes_per_second: Optional[int] = Field(default=None, ge=0, le=50_000)
    bulk_update_every_s: Optional[int] = Field(default=None, ge=0, le=3600)
    overflow_policy: Optional[Literal["alert", "disk", "redistribute"]] = None


class OverflowAlertDTO(BaseModel):
    """Черга заповнюється: сповіщення адміністратору з вибором дії."""
    level: str                    # warning (≥ 80 % буфера) | full (буфер повний — джерело пригальмовано)
    used: int                     # рядків чекає в пам'яті (буфер + черги вузлів)
    limit: int                    # buffer_limit
    since: str                    # з якого часу
    node: Optional[str] = None    # вузол із найбільшою чергою — до нього застосовуються дії
    node_rows: int = 0
    actions: List[str] = []       # доступні дії: clear | disk | redistribute


class OverflowActionRequest(BaseModel):
    action: Literal["clear", "disk", "redistribute"]
    node: str
    confirm: bool = False         # обов'язково для clear: рядки буде відкинуто назавжди


class OverflowActionResultDTO(BaseModel):
    action: str
    node: str
    rows: int                     # скільки рядків оброблено
    message: str


class ShutdownSummaryDTO(BaseModel):
    """Підсумок плавної зупинки генератора."""
    written: int                  # дописано в БД під час зупинки
    left_in_memory: int           # не встигли — лишились у копії буфера на диску (якщо вона є)
    journal_ok: bool              # копія буфера на диску є й пишеться
    spilled: int = 0              # вивантажено на диск адміністратором — чекають повернення вузла
    staged: int = 0               # у missions_overflow на воркерах
    seconds: float = 0.0
    timed_out: bool = False


class GeneratorStatusDTO(BaseModel):
    settings: GeneratorSettingsDTO
    state: str                    # running | partial | paused | retrying
    generated: int                # прийнято від джерела даних (згенеровано)
    inserted: int                 # підтверджено записаних у БД
    pending: int                  # у буфері: прийнято, але ще не записано
    buffer_limit: int
    failed_attempts: int          # невдалих спроб запису (пачки повторюються, а не губляться)
    updated: int
    deleted: int
    bulk_updates: int
    es_failures: int
    last_error: Optional[str] = None
    last_error_at: Optional[str] = None
    retrying_since: Optional[str] = None
    # Рядки, що чекають, поки вузол знову прийме запис: вузол -> кількість (уже входять у pending).
    # Інші вузли тим часом пишуть далі (стан partial)
    parked: Dict[str, int] = {}
    # Рядки вузла, вивантажені на диск («Вивантажити на диск») і перенесені на інші вузли в missions_overflow
    # («Перерозподілити»): теж входять у pending, бо в основній таблиці їх ще немає
    spilled: Dict[str, int] = {}
    staged: Dict[str, int] = {}
    discarded: int = 0            # рядків відкинуто адміністратором («Очистити чергу вузла»)
    memory_pending: int = 0       # з pending — у пам'яті; саме воно обмежене buffer_limit
    # Копія буфера на диску: True — пишеться; False — не вдається (диск заповнений, немає прав): запис іде
    # далі з пам'яті, але падіння застосунку втратить незаписані рядки; None — копію вимкнено (без SPOOL_DIR)
    journal_ok: Optional[bool] = None
    overflow: Optional[OverflowAlertDTO] = None


class ShadowReadSettingsDTO(BaseModel):
    """Фонове («тіньове») читання з основної БД — навантаження на читання під час запису."""
    reads_per_second: int = Field(default=0, ge=0, le=20_000)   # 0 — вимкнено
    max_in_flight: int = Field(default=32, ge=1, le=256)        # більше одночасних читань — зайві пропускаються
    repeat_ratio: float = Field(default=0.15, ge=0.0, le=0.2)   # частка навмисних повторів (вимога: ≤ 20 %)


class ShadowReadSettingsPatch(BaseModel):
    reads_per_second: Optional[int] = Field(default=None, ge=0, le=20_000)
    max_in_flight: Optional[int] = Field(default=None, ge=1, le=256)
    repeat_ratio: Optional[float] = Field(default=None, ge=0.0, le=0.2)


class ShadowReadStatusDTO(BaseModel):
    settings: ShadowReadSettingsDTO
    in_flight: int                 # читань, що виконуються зараз
    completed: int                 # усього виконано (з помилками)
    errors: int
    skipped: int                   # не запущено: уже max_in_flight одночасних (БД не встигає)
    repeats: int                   # запитів, які вже виконувались раніше
    repeat_pct: float              # repeats / completed, %
    reads_per_second: float        # фактично за останні 10 с
    latency_avg_ms: Optional[float] = None   # за останні 10 с
    latency_p95_ms: Optional[float] = None
    by_kind: Dict[str, int] = {}   # скільки читань кожного виду
    last_error: Optional[str] = None


class MetricSampleDTO(BaseModel):
    """Одна точка часового ряду (знімок кожні кілька секунд)."""
    t: float                      # секунди від старту застосунку
    at: str                       # ISO-час
    insert_rate: float
    update_rate: float
    delete_rate: float
    sql_batch_ms: Optional[float] = None   # середній час запису однієї пачки в БД за вікно
    es_batch_ms: Optional[float] = None    # середній час індексації пачки в Elasticsearch
    pending: int = 0
    total_rows: int = 0
    db_size_bytes: Optional[int] = None
    target_rate: Optional[float] = None    # None — режим «максимум»
    state: str = "running"
    # Запис по вузлах: рядків/с, підтверджених кожним вузлом, і скільки рядків чекає в черзі вузла.
    # Демонстрація відмови: швидкість живих вузлів не змінюється, черга вимкненого росте
    node_rates: Dict[str, float] = {}
    node_queued: Dict[str, int] = {}
    generate_rate: float = 0.0             # рядків/с, які згенерувало джерело (до запису в БД)
    # Швидкість за самою БД (count за created_at) — останній замір; стосується вікна, що закінчилось
    # db_rate_lag_s с тому, тож на графіку малюється зі зсувом
    db_insert_rate: Optional[float] = None


class BenchmarkStartRequest(BaseModel):
    label: str = Field(default="", max_length=80)
    duration_s: int = Field(default=300, ge=10, le=4 * 3600)
    max_speed: bool = True
    docs_per_second: int = Field(default=5000, ge=1, le=200_000)


class BenchmarkRunDTO(BaseModel):
    id: str
    label: str
    topology: str                 # напр. "3 воркери" / "1 вузол"
    nodes: int                    # вузлів, що зберігають шарди
    started_at: str
    duration_s: float
    planned_s: int
    status: str                   # running | done | stopped
    settings: GeneratorSettingsDTO
    inserted: int = 0
    avg_rate: float = 0.0
    first_min_rate: Optional[float] = None
    last_min_rate: Optional[float] = None
    change_pct: Optional[float] = None     # (останнє вікно - перше) / перше, %
    window_s: float = 60                   # довжина «першого» і «останнього» вікна
    warmup_s: float = 0                    # пропущений розгін на початку (перше вікно — після нього)
    peak_rate: float = 0.0
    p50_batch_ms: Optional[float] = None
    p95_batch_ms: Optional[float] = None
    rows_start: int = 0
    rows_end: int = 0
    size_start: Optional[int] = None
    size_end: Optional[int] = None
    failed_attempts: int = 0
    series: List[List[float]] = []          # [[секунда від старту, рядків/с], ...] (проріджено)


class DeleteResultDTO(BaseModel):
    scope: str                    # filter | all | id
    deleted_rows: int
    took_ms: float
    search_note: str = ""
    caches_cleared: int = 0
    size_before: Optional[int] = None
    size_after: Optional[int] = None


class VacuumResultDTO(BaseModel):
    took_ms: float
    full: bool
    size_before: Optional[int] = None
    size_after: Optional[int] = None


class NodeHealthDTO(BaseModel):
    node: str                     # host:port
    role: str                     # coordinator | worker
    up: bool
    latency_ms: Optional[float] = None
    shards: int = 0
    error: Optional[str] = None
    since: Optional[str] = None   # коли змінився стан


class BreakerStatusDTO(BaseModel):
    """Запобіжник (circuit breaker) залежності — Redis або Elasticsearch."""
    name: str
    state: str                    # closed | open | half_open
    failures: int = 0             # помилок підряд
    failure_threshold: int
    open_seconds: float
    opened_at: Optional[str] = None
    retry_in_s: float = 0.0       # через скільки секунд пробний запит
    trips: int = 0                # скільки разів відкривався
    rejected: int = 0             # запитів відхилено одразу, без очікування тайм-ауту
    last_error: Optional[str] = None


class ClusterEventDTO(BaseModel):
    at: str
    level: str                    # info | warn | ok
    message: str


class ResilienceSnapshotDTO(BaseModel):
    at: str
    rows: int
    inserted_total: int
    deleted_total: int
    generated_total: int = 0
    pending: int = 0
    per_node: Dict[str, int] = {}


class ResilienceCheckDTO(BaseModel):
    snapshot: ResilienceSnapshotDTO
    checked_at: str
    inserted_since: int
    deleted_since: int
    expected_rows: int
    actual_rows: int
    lost_rows: int                # expected - actual: має бути 0
    generated_since: int = 0      # згенеровано після знімка = записано + приріст буфера
    pending: int                  # якщо > 0 — буфер ще дописується, перевірку варто повторити
    per_node_after: Dict[str, int] = {}
    ok: bool


# ---- П. 15: пошук ----
class SearchHitDTO(BaseModel):
    mission: MissionDTO
    # поле -> фрагменти з <mark>…</mark>; текст уже HTML-екранований (encoder: html)
    highlights: Dict[str, List[str]] = {}


class SearchPageDTO(BaseModel):
    """Те, що повертає пошуковий індекс (і що кешується в Redis)."""
    total: int
    items: List[SearchHitDTO]
    # False — total лише нижня межа («понад N»): точно рахувати сотні мільйонів збігів дорого (секунди),
    # а для сторінок результатів вистачає перших N (див. ElasticsearchMissionSearchAdapter.TOTAL_HITS_CAP)
    total_exact: bool = True


class SearchResultDTO(SearchPageDTO):
    query: str
    cache: str  # "HIT" | "MISS"
    took_ms: float
    # "index" — з Elasticsearch (або кешу); "db" — ES недоступний, пошук лише за фільтрами виконано в SQL
    source: Literal["index", "db"] = "index"
    # False — Redis недоступний: пошук виконано без кешу (результат не збережено)
    cache_available: bool = True
    # Пояснення для користувача, коли пошук виконано не в Elasticsearch (source="db")
    note: str = ""


class RecentQueryDTO(BaseModel):
    query: str
    filters: Dict[str, Any] = {}
    total: int
    total_exact: bool = True
    status: str  # "Знайдено" | "Пусто"
    cache: str
    at: str  # ISO-час


class SearchSyncStatusDTO(BaseModel):
    """Наскільки пошуковий індекс відстає від БД (application/search_sync.py)."""
    pending: int            # місій чекає доіндексації
    full: bool              # потрібна повна перебудова індексу
    rebuilding: bool        # вона триває зараз


# ---- П. 13: шардінг ----
class ShardInfoDTO(BaseModel):
    shard_id: int
    node: str
    rows: Optional[int] = None          # None — вузол не відповів вчасно
    size_bytes: Optional[int] = None


class NodeTotalDTO(BaseModel):
    node: str
    shards: int
    rows: int


class ShardDistributionDTO(BaseModel):
    distribution_column: str
    total_rows: int
    shards: List[ShardInfoDTO]
    nodes: List[NodeTotalDTO]
    approximate: bool = False           # рядки — оцінка зі статистики PostgreSQL, а не count(*)
    warnings: List[str] = []            # які частини не вдалося отримати (таймаут, блокування)


class ExplainDTO(BaseModel):
    label: str
    sql: str
    task_count: Optional[int]
    plan: str


# ---- П. 14: map-reduce ----
class ShardMapResultDTO(BaseModel):
    node: str
    shard_tables: List[str]
    rows: int
    map_ms: float
    partial: Any


class MapReduceResultDTO(BaseModel):
    job: str
    result: Any
    per_node: List[ShardMapResultDTO]
    map_ms: float  # тривалість усієї паралельної фази map
    reduce_ms: float
    coordinator_result: Any
    coordinator_ms: float
    match: bool

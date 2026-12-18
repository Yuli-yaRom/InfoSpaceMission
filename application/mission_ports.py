from abc import ABC, abstractmethod
from typing import Any, AsyncContextManager, AsyncIterator, Dict, List, Optional, Tuple

from domain.dtos import RecommendationDTO
from domain.mission_dtos import (
    AstronautDTO, AstronautMissionsPageDTO, AstronautProfileDTO, AstronautSearchResultDTO, BenchmarkRunDTO, BenchmarkStartRequest, ClusterEventDTO, DeleteResultDTO, ExplainDTO,
    GeneratorSettingsDTO, GeneratorSettingsPatch, GeneratorStatusDTO, MapReduceResultDTO, MissionDetailsDTO,
    MetricSampleDTO, MissionCreateRequest, MissionDTO, MissionFilter, MissionPageDTO,
    NodeHealthDTO, OverflowActionResultDTO, ShutdownSummaryDTO, RecentQueryDTO, ResilienceCheckDTO, ResilienceSnapshotDTO, SearchPageDTO,
    SearchResultDTO, ShadowReadSettingsDTO, ShadowReadSettingsPatch, ShadowReadStatusDTO, ShardDistributionDTO,
    StatsDTO, VacuumResultDTO,
)


# ---- Вхідні порти (use cases) ----
class MissionQueryUseCase(ABC):
    @abstractmethod
    async def list_missions(self, flt: MissionFilter) -> MissionPageDTO: ...

    @abstractmethod
    async def get_mission(self, mission_id: str) -> Optional[MissionDTO]: ...

    @abstractmethod
    async def get_details(self, mission_id: str) -> Optional[MissionDetailsDTO]: ...

    @abstractmethod
    async def get_stats(self) -> StatsDTO: ...


class MissionCommandUseCase(ABC):
    @abstractmethod
    async def create_mission(self, request: MissionCreateRequest) -> MissionDTO: ...

    @abstractmethod
    async def create_missions(self, requests: List[MissionCreateRequest]) -> List[MissionDTO]: ...

    async def submit_mission(self, request: MissionCreateRequest) -> Tuple[MissionDTO, bool]:
        """Ручне додавання: (місія, чи поставлена в чергу замість запису в БД)."""
        return await self.create_mission(request), False


class MissionSearchUseCase(ABC):
    """П. 15: повнотекстовий пошук (Elasticsearch) з кешем cache-aside (Redis)."""

    @abstractmethod
    async def search(self, text: str, flt: MissionFilter) -> SearchResultDTO: ...

    @abstractmethod
    async def recent(self, limit: int = 20) -> List[RecentQueryDTO]: ...


class GetRecommendationsUseCase(ABC):
    """Схожі місії (Elasticsearch more_like_this + кеш у Redis)."""

    @abstractmethod
    async def recommend(self, mission_id: str, limit: int = 5) -> List[RecommendationDTO]: ...


class ShardingUseCase(ABC):
    """П. 13: розподіл даних по шардах і план виконання запитів."""

    @abstractmethod
    async def distribution(self) -> ShardDistributionDTO: ...

    @abstractmethod
    async def explain(self, body: str) -> List[ExplainDTO]: ...

    @abstractmethod
    async def rebalance(self) -> str: ...

    @abstractmethod
    async def rebalance_status(self) -> Dict[str, Any]: ...


class MapReduceUseCase(ABC):
    """П. 14: власний map-reduce поверх шардів."""

    @abstractmethod
    async def run(self, job: str) -> MapReduceResultDTO: ...


# ---- Вихідні порти ----
class MissionRepositoryPort(ABC):
    """Основне сховище — SQL (PostgreSQL / Citus)."""

    @abstractmethod
    async def save(self, mission: MissionDTO) -> None: ...

    @abstractmethod
    async def save_many(self, missions: List[MissionDTO]) -> None: ...

    @abstractmethod
    async def find_by_id(self, mission_id: str) -> Optional[MissionDTO]: ...

    @abstractmethod
    async def find_details(self, mission_id: str) -> Optional[MissionDetailsDTO]:
        """Місія разом із записами довідників агентств і небесних тіл."""

    @abstractmethod
    async def find_by_ids(self, ids: List[str]) -> List[MissionDTO]:
        """Наявні місії з переліку (відсутні id просто пропускаються)."""

    @abstractmethod
    async def find_by_filters(self, flt: MissionFilter) -> List[MissionDTO]: ...

    @abstractmethod
    async def count(self, flt: Optional[MissionFilter] = None) -> int: ...

    @abstractmethod
    def iter_batches(self, batch_size: int = 1000) -> AsyncIterator[List[MissionDTO]]:
        """Усі місії пачками (для переіндексації в Elasticsearch)."""

    # ---- Навантажувальне тестування, модифікації, видалення ----
    @abstractmethod
    async def insert_bulk(self, missions: List[MissionDTO], idempotent: bool = False) -> int:
        """Швидкий масовий запис (у PostgreSQL — COPY). idempotent=True — повтор пачки після
        збою: рядки, що вже є (той самий id), пропускаються (ON CONFLICT DO NOTHING).
        Повертає кількість справді доданих рядків."""

    @abstractmethod
    async def update_status(self, ids: List[str], status: str) -> int: ...

    @abstractmethod
    async def update_status_by_filter(self, flt: MissionFilter, status: str) -> int:
        """Масове оновлення (зачіпає всі шарди) — «важкий» запит на модифікацію."""

    @abstractmethod
    async def delete_ids(self, ids: List[str]) -> int: ...

    @abstractmethod
    async def delete_by_filter(self, flt: MissionFilter) -> int: ...

    @abstractmethod
    async def delete_all(self) -> None:
        """Повне видалення (TRUNCATE): миттєво звільняє місце на диску."""

    async def count_created_between(self, older_s: float, newer_s: float) -> Optional[int]:
        """Скільки рядків БД вставила в проміжку (now() − older_s, now() − newer_s] за власним годинником
        (created_at). Швидкість запису, виміряна самою БД, а не лічильником застосунку. None — не вміє."""
        return None

    async def ensure_background_indexes(self) -> None:
        """Індекси, що на великій таблиці будуються у фоні (для БД; в пам'яті не потрібні)."""

    async def find_by_text(self, words: List[str], flt: MissionFilter, timeout_s: float) -> List[MissionDTO]:
        """Спрощений пошук без Elasticsearch: кожне слово — підрядок назви, звіту чи опису (без морфології й
        опечаток), разом із фільтрами; порядок — як у списку місій. Довше timeout_s — виняток (тайм-аут)."""
        raise NotImplementedError

    async def count_up_to(self, flt: MissionFilter, cap: int) -> int:
        """count(*) за фільтром, але не більше cap: точний підрахунок на сотнях мільйонів рядків — десятки
        секунд, а для сторінок вистачає знати, чи є далі."""
        return min(await self.count(flt), cap)

    @abstractmethod
    async def storage_bytes(self) -> Optional[int]:
        """Розмір таблиці з індексами на всіх вузлах (None — невідомо/недоступно)."""

    @abstractmethod
    async def vacuum(self, full: bool = False) -> None: ...

    @abstractmethod
    async def db_now(self) -> Optional[Any]:
        """Час БД (годинник, що заповнює created_at); None — сховище без created_at."""

    @abstractmethod
    async def count_created_before(self, moment: Any) -> int:
        """Кількість рядків, вставлених не пізніше моменту `moment` (див. db_now)."""

    @abstractmethod
    async def sample_ids(self, n: int) -> List[str]:
        """До n випадкових id наявних місій (для фонового читання); дешево навіть на сотнях мільйонів рядків."""


class AstronautUseCase(ABC):
    """Астронавти: пошук по біографіях і профіль із місіями (перехід від місії до екіпажу)."""

    @abstractmethod
    async def search(self, text: str, limit: int = 50) -> AstronautSearchResultDTO: ...

    @abstractmethod
    async def profile(self, astronaut_id: str, limit: int = 10, offset: int = 0) -> Optional[AstronautProfileDTO]: ...


class AstronautRepositoryPort(ABC):
    """Довідник астронавтів і зв'язок mission_crew в основному сховищі."""

    @abstractmethod
    async def list_all(self) -> List[AstronautDTO]: ...

    @abstractmethod
    async def get(self, astronaut_id: str) -> Optional[AstronautDTO]: ...

    @abstractmethod
    async def missions_of(self, astronaut_id: str, limit: int, offset: int) -> AstronautMissionsPageDTO:
        """Місії астронавта від найранішої, сторінкою; total — усього місій."""


class AstronautSearchPort(ABC):
    """Повнотекстовий пошук по біографіях астронавтів — Elasticsearch."""

    @abstractmethod
    async def index_many(self, astronauts: List[AstronautDTO]) -> None: ...

    @abstractmethod
    async def search(self, text: str, limit: int) -> AstronautSearchResultDTO: ...


class MissionSearchPort(ABC):
    """Пошуковий індекс — Elasticsearch."""

    @abstractmethod
    async def index_many(self, missions: List[MissionDTO]) -> None: ...

    @abstractmethod
    async def count(self) -> int: ...

    async def count_filtered(self, flt: MissionFilter) -> Optional[int]:
        """Точна кількість місій за фільтрами (без тексту). None — індекс цього не вміє."""
        return None

    @abstractmethod
    async def search(self, text: str, flt: MissionFilter) -> SearchPageDTO: ...

    async def get_by_id(self, mission_id: str) -> Optional[MissionDTO]:
        """Місія з індексу — резервне джерело, коли шард із нею недоступний. None — немає в індексі."""
        return None

    @abstractmethod
    async def find_similar(self, mission: MissionDTO, limit: int) -> List[MissionDTO]: ...

    @abstractmethod
    async def update_status(self, ids: List[str], status: str) -> None: ...

    @abstractmethod
    async def update_status_by_filter(self, flt: MissionFilter, status: str) -> None: ...

    @abstractmethod
    async def delete_ids(self, ids: List[str], wait_visible: bool = False) -> None:
        """wait_visible — повернутись, лише коли видалення вже видно пошуку (для видалення людиною з UI/API;
        генератору чекати не треба)."""

    @abstractmethod
    async def delete_by_filter(self, flt: MissionFilter) -> str:
        """Повертає коротку примітку для UI (напр. «видалення у фоні, задача …»)."""

    @abstractmethod
    async def clear(self) -> None:
        """Видалити всі документи (перестворити індекс)."""


class RecommendationCachePort(ABC):
    """Кеш рекомендацій — Redis."""

    @abstractmethod
    async def get(self, mission_id: str) -> Optional[List[RecommendationDTO]]: ...

    @abstractmethod
    async def put(self, mission_id: str, items: List[RecommendationDTO]) -> None: ...

    @abstractmethod
    async def clear(self) -> int:
        """Скинути кеш (після видалення даних). Повертає кількість видалених ключів."""


class SearchCachePort(ABC):
    """Кеш результатів пошуку — Redis, ключ search:<hash>, TTL."""

    @abstractmethod
    async def get(self, key: str) -> Optional[SearchPageDTO]: ...

    @abstractmethod
    async def put(self, key: str, page: SearchPageDTO, ttl_seconds: int) -> None: ...

    @abstractmethod
    async def clear(self) -> int: ...


class RecentQueriesPort(ABC):
    """Список останніх запитів — Redis LPUSH + LTRIM."""

    @abstractmethod
    async def push(self, entry: RecentQueryDTO, keep: int = 20) -> None: ...

    @abstractmethod
    async def list(self, limit: int = 20) -> List[RecentQueryDTO]: ...


class ShardingInfoPort(ABC):
    @abstractmethod
    async def distribution(self) -> ShardDistributionDTO: ...

    @abstractmethod
    async def explain(self, body: str) -> List[ExplainDTO]: ...

    @abstractmethod
    async def rebalance(self) -> str:
        """Запустити перенесення шардів на нові вузли (напр. воркер на іншому комп'ютері)."""

    @abstractmethod
    async def rebalance_status(self) -> Dict[str, Any]: ...


class ShardMapPort(ABC):
    """Прямий доступ до вузлів-шардів в обхід координатора (для map-фази).

    Часткові результати (partial) мають форму, яку очікує MapReduceService:
      decades: {decade: [total, completed, failed]}
      terms:   {body: {term: count}}
    """

    @abstractmethod
    async def cutoff(self) -> Optional[Any]:
        """Момент зрізу за годинником БД: рахуються лише рядки, вставлені до нього.
        Генератор пише постійно, тож без зрізу map і перевірка побачили б різні дані."""

    @abstractmethod
    async def placements(self) -> Dict[str, List[str]]:
        """Вузол -> активні таблиці-шарди на ньому (лише активні розміщення)."""

    @abstractmethod
    async def run_map(self, node: str, shard_tables: List[str], job: str,
                      cutoff: Optional[Any] = None) -> Tuple[int, Any]:
        """Повертає (кількість рядків, частковий результат) для шардів одного вузла."""

    @abstractmethod
    async def run_on_coordinator(self, job: str, cutoff: Optional[Any] = None) -> Any:
        """Та сама агрегація через координатор (для перевірки результату)."""


class GeneratorControlPort(ABC):
    """Генератор навантаження (джерело даних). Реалізація — FakeGeneratorAdapter;
    генератор іншого учасника команди може реалізувати той самий порт."""

    @abstractmethod
    def settings(self) -> GeneratorSettingsDTO: ...

    @abstractmethod
    def update(self, patch: GeneratorSettingsPatch) -> GeneratorSettingsDTO: ...

    @abstractmethod
    def status(self) -> GeneratorStatusDTO: ...

    @abstractmethod
    def forget_ids(self) -> None:
        """Забути id, які генератор використовує для UPDATE/DELETE (після повного видалення)."""

    @abstractmethod
    def counters(self) -> Dict[str, float]:
        """Кумулятивні лічильники: inserted, updated, deleted, failed_attempts, sql_ms_sum,
        sql_batches, es_ms_sum, es_batches, pending."""

    @abstractmethod
    def batch_latencies_since(self, t_monotonic: float) -> List[float]:
        """Час запису кожної пачки (мс) з моменту t (для перцентилів у замірі)."""

    def node_counters(self) -> Dict[str, int]:
        """Підтверджено записаних рядків окремо по вузлах (кумулятивно). Порожньо — без поділу за вузлами."""
        return {}

    async def shutdown(self, timeout: float) -> Optional[ShutdownSummaryDTO]:
        """Плавна зупинка: перестати генерувати й дописати буфер (не довше timeout с)."""
        return None

    async def overflow_action(self, action: str, node: str, confirm: bool = False) -> OverflowActionResultDTO:
        """Рішення адміністратора про чергу вузла: clear | disk | redistribute (див. FakeGeneratorAdapter)."""
        raise NotImplementedError("цей генератор не підтримує дій із чергою")

    @abstractmethod
    def quiesced(self, timeout: float = 30.0) -> AsyncContextManager[None]:
        """Тимчасово зупинити нові операції з БД. Якщо поточні не завершились за timeout —
        TimeoutError (краще помилка, ніж неточний підрахунок)."""

    @abstractmethod
    def deletes_held(self) -> AsyncContextManager[None]:
        """Не виконувати DELETE генератора, поки рахується таблиця (вставки тривають)."""


class ShadowReadUseCase(ABC):
    """Фонове читання з БД із регульованою швидкістю (повзунок) і лічильником поточних читань."""

    @abstractmethod
    def settings(self) -> ShadowReadSettingsDTO: ...

    @abstractmethod
    def update(self, patch: ShadowReadSettingsPatch) -> ShadowReadStatusDTO: ...

    @abstractmethod
    def status(self) -> ShadowReadStatusDTO: ...


class WriteRouterPort(ABC):
    """Який вузол зберігає рядок: генератор ділить пачку за вузлами й пише їх незалежно, тож відмова
    одного вузла не зупиняє запис на інші."""

    @abstractmethod
    async def nodes_for(self, ids: List[str]) -> List[str]:
        """Вузол (host:port) для кожного id, у тому самому порядку."""


class ClusterHealthPort(ABC):
    """Стан вузлів кластера: чи відповідає кожен вузол напряму (в обхід координатора)."""

    @abstractmethod
    async def health(self) -> List[NodeHealthDTO]: ...


class BenchmarkStorePort(ABC):
    """Збережені результати замірів. Файл спільний для різних топологій (1 вузол / 3 воркери),
    тож результати можна порівняти в одній таблиці."""

    @abstractmethod
    async def save(self, run: BenchmarkRunDTO) -> None: ...

    @abstractmethod
    async def list(self) -> List[BenchmarkRunDTO]: ...

    @abstractmethod
    async def delete(self, run_id: str) -> bool: ...


# ---- Відмовостійкість: стан, що переживає падіння застосунку ----
class BufferJournalPort(ABC):
    """Копія буфера генератора на диску: пачка лежить тут, доки БД не підтвердить запис."""

    @abstractmethod
    def new_key(self) -> str: ...

    @abstractmethod
    def append(self, key: str, rows: List[MissionDTO]) -> None: ...

    @abstractmethod
    def remove(self, key: str) -> None: ...

    @abstractmethod
    def load(self) -> List[Tuple[str, List[MissionDTO]]]:
        """Незаписані пачки з попереднього запуску, від найстарішої."""


class OverflowSpillPort(ABC):
    """«Вивантажити на диск»: черга вузла, що не приймає запис, переноситься з пам'яті у файли.
    Пам'ять звільняється для інших вузлів, рядки дописуються з диска, коли вузол повернеться."""

    @abstractmethod
    def save(self, node: str, rows: List[MissionDTO]) -> str:
        """Записати рядки у новий файл (повністю, з fsync) і повернути його ключ."""

    @abstractmethod
    def list(self) -> List[Tuple[str, str, int]]:
        """Наявні файли: (вузол, ключ, рядків), від найстарішого."""

    @abstractmethod
    def load(self, node: str, key: str) -> List[MissionDTO]: ...

    @abstractmethod
    def remove(self, node: str, key: str) -> None: ...


class OverflowStagingPort(ABC):
    """«Перерозподілити на інші вузли». Рядок вимкненого вузла не можна записати в чужий шард: шард
    визначає хеш id, і Citus шукав би рядок лише там. Тому рядки тимчасово лежать у звичайній
    (нерозподіленій) таблиці missions_overflow на живих воркерах і переносяться у свій шард, коли
    їхній вузол повернеться."""

    @abstractmethod
    async def stage(self, target_node: str, rows: List[MissionDTO]) -> str:
        """Записати рядки на один із живих вузлів (не target_node). Повертає вузол, що їх прийняв."""

    @abstractmethod
    async def counts(self) -> Dict[str, int]:
        """Скільки рядків чекає: вузол призначення -> рядків (з доступних вузлів)."""

    @abstractmethod
    async def take(self, target_node: str, limit: int) -> Tuple[Optional[str], List[MissionDTO]]:
        """До limit найстаріших рядків для target_node: (вузол, де вони лежать, рядки)."""

    @abstractmethod
    async def remove(self, holder: str, ids: List[str]) -> None:
        """Прибрати перенесені рядки з тимчасової таблиці вузла holder."""


class SearchBacklogPort(ABC):
    """Черга id, які треба доіндексувати (див. application/search_sync.py)."""

    @abstractmethod
    def load(self) -> Tuple[List[str], bool]:
        """(id, чи потрібна повна перебудова індексу)"""

    @abstractmethod
    def add(self, ids: List[str]) -> None: ...

    @abstractmethod
    def replace(self, ids: List[str], full: bool) -> None: ...


class RowStorePort(ABC):
    """Таблиця місій «як є»: рядок — словник з усіма колонками, разом із created_at (з часовим
    поясом UTC), щоб копія нічого не губила, а рядки з різних СУБД можна було порівняти."""

    @abstractmethod
    async def prepare(self) -> None:
        """Створити таблицю, якщо її немає."""

    @abstractmethod
    async def count(self) -> int: ...

    @abstractmethod
    def read_batches(self, batch_size: int) -> AsyncIterator[List[Dict[str, Any]]]: ...

    @abstractmethod
    async def write_rows(self, rows: List[Dict[str, Any]]) -> None:
        """Записати пачку цілком або не записати нічого; рядки з наявним id пропускаються."""

    @abstractmethod
    async def fetch_rows(self, ids: List[str]) -> List[Dict[str, Any]]: ...


# ---- Вхідні порти навантажувального тестування ----
class DataAdminUseCase(ABC):
    @abstractmethod
    async def delete_one(self, mission_id: str) -> DeleteResultDTO: ...

    @abstractmethod
    async def delete_by_filter(self, flt: MissionFilter) -> DeleteResultDTO: ...

    @abstractmethod
    async def delete_all(self) -> DeleteResultDTO: ...

    @abstractmethod
    async def vacuum(self, full: bool) -> VacuumResultDTO: ...

    @abstractmethod
    async def preview(self, flt: MissionFilter) -> int: ...


class MetricsUseCase(ABC):
    @abstractmethod
    async def stats(self) -> StatsDTO: ...

    @abstractmethod
    async def recount(self) -> StatsDTO: ...

    @abstractmethod
    def samples(self, since_t: Optional[float] = None) -> List[MetricSampleDTO]: ...

    @abstractmethod
    def to_csv(self) -> str: ...


class BenchmarkUseCase(ABC):
    @abstractmethod
    async def start(self, req: BenchmarkStartRequest) -> BenchmarkRunDTO: ...

    @abstractmethod
    async def stop(self) -> Optional[BenchmarkRunDTO]: ...

    @abstractmethod
    def current(self) -> Optional[BenchmarkRunDTO]: ...

    @abstractmethod
    def is_running(self) -> bool: ...

    @abstractmethod
    async def history(self) -> List[BenchmarkRunDTO]: ...

    @abstractmethod
    async def delete(self, run_id: str) -> bool: ...


class ResilienceUseCase(ABC):
    @abstractmethod
    async def health(self) -> List[NodeHealthDTO]: ...

    @abstractmethod
    def events(self, limit: int = 50) -> List[ClusterEventDTO]: ...

    @abstractmethod
    async def snapshot(self) -> ResilienceSnapshotDTO: ...

    @abstractmethod
    async def check(self) -> ResilienceCheckDTO: ...

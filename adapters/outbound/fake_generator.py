"""Генератор навантаження (імітація джерела даних; замінюється на генератор Катерини —
достатньо реалізувати той самий GeneratorControlPort).

Як пише:
* продюсер створює пачки (`batch_size` рядків) і кладе їх у буфер: у режимі «N док/с» — рівно
  стільки, скільки задано, у режимі «максимум» — щоб записувачі ніколи не простоювали;
* `writers` паралельних записувачів беруть пачки з буфера, ділять кожну за вузлами, що зберігають
  рядки (WriteRouterPort), і пишуть частини в БД через COPY — незалежно одна від одної;
* якщо вузол не прийняв свою частину (недоступний), вона НЕ відкидається, а стає в чергу цього вузла.
  Поки черга не порожня, нові рядки вузла одразу йдуть туди ж, а окремий цикл повторює запис черги
  (ідемпотентно, ON CONFLICT DO NOTHING) з паузою, поки вузол не прийме. Решта вузлів пишуть далі
  (стан partial). Усе, що чекає (буфер + черги вузлів), обмежене `buffer_limit` рядків, далі продюсер
  пригальмовує (backpressure). Отже згенеровано = записано + у буфері — жоден рядок не губиться;
* якщо не відповідає координатор (не вдається навіть визначити вузли), записувачі повторюють пачку
  цілком, як і без поділу за вузлами (стан retrying);
* копія буфера лежить на диску (BufferJournalPort): після падіння застосунку незаписані пачки
  читаються звідти й дописуються (теж ідемпотентно);
* якщо черга заповнилась (вузол довго недоступний), адміністратор отримує сповіщення й вирішує:
  очистити чергу вузла, вивантажити її на диск або перерозподілити на інші вузли (overflow_action);
* окремий цикл (бонус) виконує UPDATE / DELETE за id і масові UPDATE під час запису.
"""
import asyncio
import itertools
import logging
import random
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from typing import Callable, Deque, Dict, List, Optional, Tuple

from adapters.outbound.reference_data import ASTRONAUTS
from application.mission_ports import (
    BufferJournalPort, GeneratorControlPort, OverflowSpillPort, OverflowStagingPort, WriteRouterPort,
)
from application.mission_services import MissionCommandService
from application.write_ledger import now_iso
from domain.mission_dtos import (
    CrewAssignmentDTO, GeneratorSettingsDTO, GeneratorSettingsPatch, GeneratorStatusDTO, MissionDTO, MissionFilter,
    OverflowActionResultDTO, OverflowAlertDTO, ShutdownSummaryDTO,
)

log = logging.getLogger(__name__)

# Шаблони звітів з різними формами слів (landed / landing / lands, sample / sampled / sampling),
# щоб стемінг аналізатора english був помітний у пошуку, а word count (п. 14) мав реальні дані
_OPENINGS = [
    "The {kind} landed safely on {body} after a long cruise.",
    "Landing on {body} was confirmed by the ground station.",
    "The {kind} lands near an old impact crater on {body}.",
    "The {kind} entered orbit around {body} and began mapping the surface.",
    "Mission control lost contact with the {kind} during descent to {body}.",
]
_FINDINGS = [
    "Instruments sampled the soil and detected traces of {thing}.",
    "Sampling of the regolith revealed {thing}.",
    "The team collected a rock sample rich in {thing}.",
    "Cameras photographed layered terrain that may contain {thing}.",
    "Radar measurements suggest {thing} below the surface.",
    "Spectrometers measured {thing} in the thin atmosphere.",
]
_CLOSINGS = [
    "The data were transmitted to Earth for analysis.",
    "Engineers are planning an extended mission.",
    "A dust storm reduced solar power for several weeks.",
    "The results will guide future crewed exploration.",
    "",
]
_THINGS = ["water ice", "methane", "iron oxide", "sulphur", "ancient sediments", "organic molecules",
           "volcanic basalt", "frozen carbon dioxide"]
_KINDS = {"ROVER": "rover", "ORBITER": "orbiter", "LANDER": "lander", "CREWED": "crew", "PROBE": "probe"}

_TYPES = ["ROVER", "ORBITER", "LANDER", "CREWED", "PROBE"]
_BODIES = ["mars", "moon", "venus"]
_STATUSES = ["ACTIVE", "COMPLETED", "FAILED", "PLANNED"]
# Екіпаж пілотованих місій: 1–4 астронавти з довідника; перший — командир
_ASTRONAUT_IDS = [a.id for a in ASTRONAUTS]
_CREW_ROLES = ["пілот", "бортінженер", "фахівець місії"]
_AGENCIES = ["NASA", "ESA", "ISRO"]

EventSink = Callable[[str, str], None]  # (level, message)


class _Batch:
    __slots__ = ("rows", "attempts", "key", "restored", "outstanding", "unresolved")

    def __init__(self, rows: List[MissionDTO], key: Optional[str] = None, restored: bool = False):
        self.rows = rows
        self.attempts = 0           # невдалі спроби визначити вузли (координатор недоступний)
        self.key = key              # ім'я копії на диску (None — журнал вимкнено)
        self.restored = restored    # пачка з попереднього запуску: могла встигнути записатися
        self.outstanding = 0        # частин (за вузлами), ще не записаних: 0 — копію на диску видаляємо
        self.unresolved = 0         # рядків, ще не записаних і не переданих у чергу вузла


class _Group:
    """Частина пачки, що належить одному вузлу."""
    __slots__ = ("rows", "batch", "node")

    def __init__(self, rows: List[MissionDTO], batch: _Batch, node: str = ""):
        self.rows = rows
        self.batch = batch
        self.node = node


ALL_NODES = "БД"   # вузол «уся БД»: без WriteRouterPort пачка пишеться цілком


def _n(x: int) -> str:
    """12 345 — число з пробілами між тисячами (для повідомлень)."""
    return f"{x:,}".replace(",", " ")


class _IdPool:
    """Кільцевий буфер id нещодавно вставлених рядків — для випадкових UPDATE/DELETE за id
    (точковий запит, Citus надсилає його в один шард)."""

    def __init__(self, size: int = 200_000):
        self._ids: List[Optional[str]] = []
        self._size = size
        self._pos = 0

    def add(self, ids: List[str]) -> None:
        for i in ids:
            if len(self._ids) < self._size:
                self._ids.append(i)
            else:
                self._ids[self._pos] = i
                self._pos = (self._pos + 1) % self._size

    def sample(self, k: int, remove: bool = False) -> List[str]:
        if not self._ids:
            return []
        out = []
        for _ in range(k):
            j = random.randrange(len(self._ids))
            v = self._ids[j]
            if v is not None:
                out.append(v)
                if remove:
                    self._ids[j] = None
        return out

    def clear(self) -> None:
        self._ids.clear()
        self._pos = 0


class FakeGeneratorAdapter(GeneratorControlPort):
    TICK = 0.1
    MOD_TICK = 0.2

    def __init__(self, commands: MissionCommandService, settings: Optional[GeneratorSettingsDTO] = None,
                 buffer_limit: int = 100_000, retry_max_s: float = 5.0,
                 journal: Optional[BufferJournalPort] = None, router: Optional[WriteRouterPort] = None,
                 spill: Optional[OverflowSpillPort] = None, staging: Optional[OverflowStagingPort] = None):
        self._cmd = commands
        self._spill = spill          # «Вивантажити на диск» (None — дія недоступна)
        self._staging = staging      # «Перерозподілити на інші вузли» (None — дія недоступна)
        self._router = router
        self._s = settings or GeneratorSettingsDTO()
        self.buffer_limit = buffer_limit
        self._retry_max_s = retry_max_s
        self._journal = journal
        self._journal_failed = False
        self.on_event: EventSink = lambda level, msg: None

        self._queue: Deque[_Batch] = deque()
        self._queued_rows = 0
        self._in_flight_rows = 0
        self._ids = _IdPool()

        # Лічильники (кумулятивні; MetricsRecorder рахує різниці між знімками)
        self.generated = 0
        self.inserted = 0
        self.inserted_by_node: Dict[str, int] = {}   # підтверджено записаних — окремо по вузлах
        self.updated = 0
        self.deleted = 0
        self.bulk_updates = 0
        self.failed_attempts = 0
        self.sql_ms_sum = 0.0
        self.sql_batches = 0
        self.es_ms_sum = 0.0
        self.es_batches = 0
        self.batch_latencies: Deque[Tuple[float, float]] = deque(maxlen=200_000)  # (monotonic, sql_ms)

        self._last_error: Optional[str] = None
        self._last_error_at: Optional[str] = None
        self._retrying_since: Optional[float] = None
        self._retrying_since_iso: Optional[str] = None
        self._failing: set = set()   # записувачі, які не можуть визначити вузли (координатор недоступний)
        # Черги вузлів, що не прийняли запис: вузол -> частини пачок; поки черга є — вузол «припарковано»
        self._parked: Dict[str, Deque[_Group]] = {}
        self._parked_rows: Dict[str, int] = {}
        self._parked_since: Dict[str, float] = {}
        self._drainers: Dict[str, asyncio.Task] = {}
        self._node_locks: Dict[str, asyncio.Lock] = {}
        self._nodes_seen: set = set()
        # Рядки вузла поза пам'яттю: вивантажені на диск (вузол -> [(ключ файлу, рядків)]) і перенесені
        # в missions_overflow на інших воркерах (вузол -> рядків)
        self._spilled: Dict[str, Deque[Tuple[str, int]]] = {}
        self._spilled_rows: Dict[str, int] = {}
        self._staged_rows: Dict[str, int] = {}
        self.discarded = 0
        self._overflow_level: Optional[str] = None
        self._overflow_since: Optional[float] = None
        self._overflow_since_iso: Optional[str] = None
        self._overflow_full_told = False
        self._auto_task: Optional[asyncio.Task] = None
        self._auto_at = 0.0
        self._stopping = False                          # плавна зупинка: нові рядки не генеруються
        self._running = False                           # run() працює: записувачі розбирають чергу

        self._gate: Optional[asyncio.Event] = None      # закрито — нові операції з БД чекають
        self._work: Optional[asyncio.Event] = None      # у буфері з'явилась пачка
        self._space: Optional[asyncio.Event] = None     # записувач забрав пачку
        self._active = 0                                # операцій з БД, що виконуються зараз
        self._hold_deletes = 0                          # > 0 — DELETE генератора відкладено
        self._writers: Dict[int, asyncio.Task] = {}

    # ---------- GeneratorControlPort ----------
    def settings(self) -> GeneratorSettingsDTO:
        return self._s

    def update(self, patch: GeneratorSettingsPatch) -> GeneratorSettingsDTO:
        self._s = self._s.model_copy(update=patch.model_dump(exclude_none=True))
        if self._space is not None:
            self._space.set()
        return self._s

    @property
    def memory_pending(self) -> int:
        """Рядки, що чекають у пам'яті (буфер, у роботі, черги вузлів): саме вони обмежені buffer_limit."""
        return self._queued_rows + self._in_flight_rows + sum(self._parked_rows.values())

    @property
    def pending(self) -> int:
        """Усе, чого ще немає в основній таблиці: пам'ять + вивантажене на диск + missions_overflow.
        Інваріант: згенеровано = записано + pending + відкинуто адміністратором."""
        return self.memory_pending + sum(self._spilled_rows.values()) + sum(self._staged_rows.values())

    @property
    def state(self) -> str:
        if self._failing or ALL_NODES in self._parked:
            return "retrying"
        if self._parked:
            # Частина вузлів не приймає запис, решта пише; якщо не приймає жоден — це вже retrying
            return "retrying" if len(self._parked) >= len(self._nodes_seen) else "partial"
        s = self._s
        if not s.max_speed and s.docs_per_second == 0 and self.pending == 0:
            return "paused"
        return "running"

    def status(self) -> GeneratorStatusDTO:
        return GeneratorStatusDTO(
            settings=self._s, state=self.state, generated=self.generated, inserted=self.inserted,
            pending=self.pending, buffer_limit=self.buffer_limit, failed_attempts=self.failed_attempts,
            updated=self.updated, deleted=self.deleted, bulk_updates=self.bulk_updates,
            es_failures=self._cmd.es_failures, last_error=self._last_error,
            last_error_at=self._last_error_at, retrying_since=self._retrying_since_iso,
            parked=dict(self._parked_rows), spilled={k: v for k, v in self._spilled_rows.items() if v},
            staged={k: v for k, v in self._staged_rows.items() if v}, discarded=self.discarded,
            memory_pending=self.memory_pending, overflow=self._overflow_status(),
            journal_ok=None if self._journal is None else not self._journal_failed)

    def forget_ids(self) -> None:
        self._ids.clear()

    def counters(self) -> Dict[str, float]:
        return {"inserted": self.inserted, "updated": self.updated, "deleted": self.deleted,
                "failed_attempts": self.failed_attempts, "generated": self.generated,
                "sql_ms_sum": self.sql_ms_sum, "sql_batches": self.sql_batches,
                "es_ms_sum": self.es_ms_sum, "es_batches": self.es_batches, "pending": self.pending}

    def batch_latencies_since(self, t_monotonic: float) -> List[float]:
        return [ms for t, ms in self.batch_latencies if t >= t_monotonic]

    def node_counters(self) -> Dict[str, int]:
        return dict(self.inserted_by_node)

    # ---------- Пауза записів на час точного підрахунку ----------
    @asynccontextmanager
    async def quiesced(self, timeout: float = 30.0):
        """Нові операції з БД чекають, поки виконується тіло блоку; поточні — завершуються.
        Тримається лише мить: зафіксувати час БД і лічильники (сам count(*) іде вже без паузи,
        див. application/consistent_count.py)."""
        self._ensure_events()
        self._gate.clear()
        try:
            deadline = time.monotonic() + timeout
            while self._active > 0:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Генератор не завершив поточні записи за {timeout:.0f} с — "
                                       f"точний підрахунок зараз неможливий, спробуйте ще раз")
                await asyncio.sleep(0.02)
            yield
        finally:
            self._gate.set()

    @asynccontextmanager
    async def deletes_held(self):
        self._hold_deletes += 1
        try:
            yield
        finally:
            self._hold_deletes -= 1

    # ---------- Плавна зупинка ----------
    async def shutdown(self, timeout: float) -> ShutdownSummaryDTO:
        """Зупинка застосунку (SIGTERM): джерело більше не генерує рядків, а записувачі й черги вузлів
        дописують те, що вже в пам'яті, — не довше timeout секунд. Що не встигло, лишається в копії
        буфера на диску (дописується після старту), вивантажене на диск і missions_overflow — там само."""
        self._stopping = True
        start, written0 = time.monotonic(), self.inserted
        left0 = self.memory_pending
        if left0:
            log.info("Зупинка: дописуємо %d рядків із пам'яті (не довше %.0f с)", left0, timeout)
        while self.memory_pending > 0 and time.monotonic() - start < timeout:
            await asyncio.sleep(0.05)
        left = self.memory_pending
        journal_ok = self._journal is not None and not self._journal_failed
        res = ShutdownSummaryDTO(written=self.inserted - written0, left_in_memory=left, journal_ok=journal_ok,
                                 spilled=sum(self._spilled_rows.values()), staged=sum(self._staged_rows.values()),
                                 seconds=round(time.monotonic() - start, 1), timed_out=left > 0)
        extra = (f"; вивантажено на диск {res.spilled}" if res.spilled else "") + \
                (f"; у missions_overflow {res.staged}" if res.staged else "")
        if left and not journal_ok:
            log.error("Зупинка за %.1f с: дописано %d, лишилось %d рядків БЕЗ копії на диску — їх буде втрачено%s",
                      res.seconds, res.written, left, extra)
        else:
            log.info("Зупинка за %.1f с: дописано %d, лишилось на диску %d%s", res.seconds, res.written, left, extra)
        return res

    # ---------- Робочі цикли ----------
    def _ensure_events(self) -> None:
        if self._gate is None:
            self._gate = asyncio.Event()
            self._gate.set()
            self._work = asyncio.Event()
            self._space = asyncio.Event()

    async def run(self) -> None:
        self._ensure_events()
        self._running = True
        self.restore()
        mod_task = asyncio.create_task(self._modifier_loop())
        recover_task = asyncio.create_task(self._recover_overflow())
        try:
            await self._producer_loop()
        finally:
            self._running = False
            mod_task.cancel()
            recover_task.cancel()
            for t in [*self._writers.values(), *self._drainers.values()]:
                t.cancel()

    # ---------- Копія буфера на диску ----------
    def restore(self) -> None:
        """Повертає в буфер пачки, які попередній запуск не встиг записати в БД."""
        if self._journal is None:
            return
        n = 0
        try:
            saved = self._journal.load()
        except OSError as e:
            self.on_event("warn", f"Не вдалося прочитати буфер із диска: {e}")
            return
        for key, rows in saved:
            self._queue.append(_Batch(rows, key, restored=True))
            n += len(rows)
        if n:
            self._queued_rows += n
            self.generated += n
            self.on_event("ok", f"Після перезапуску з диска повернуто {n} незаписаних рядків — дописуються")
            self._work.set()

    def _persist(self, batch: _Batch, rows: List[MissionDTO]) -> None:
        if self._journal is None:
            return
        try:
            if batch.key is None:
                batch.key = self._journal.new_key()
                rows = batch.rows
            self._journal.append(batch.key, rows)
        except OSError as e:   # напр. диск заповнений: пишемо далі, але попереджаємо
            if not self._journal_failed:
                self._journal_failed = True
                self.on_event("warn", f"Буфер не зберігається на диск ({e}) — падіння застосунку "
                                      f"призведе до втрати незаписаних рядків")
                log.error("Буфер генератора не зберігається на диск: %s — ризик втрати незаписаних рядків", e)
            return
        if self._journal_failed:
            self._journal_failed = False
            self.on_event("ok", "Копія буфера на диску знову пишеться (пачки, що були в пам'яті під час збою, "
                                "копії не мають, доки не запишуться)")
            log.info("Буфер генератора знову зберігається на диск")

    def _forget(self, batch: _Batch) -> None:
        if self._journal is None or batch.key is None:
            return
        try:
            self._journal.remove(batch.key)
        except OSError as e:   # файл лишиться й буде повторений після перезапуску — без дублікатів
            log.warning("Не вдалося видалити копію пачки %s: %s", batch.key, e)

    def _sync_writers(self) -> None:
        for i in range(self._s.writers):
            t = self._writers.get(i)
            if t is None or t.done():
                self._writers[i] = asyncio.create_task(self._writer(i))

    async def _producer_loop(self) -> None:
        carry = 0.0
        last = time.monotonic()
        while True:
            self._sync_writers()
            self._check_overflow()
            if self._stopping:   # плавна зупинка: записувачі працюють далі, нових рядків немає
                await asyncio.sleep(self.TICK)
                continue
            s = self._s
            if s.max_speed:
                # Тримаємо в буфері ~2 пачки на записувача: БД завжди має роботу,
                # а пам'ять не забивається наперед згенерованими рядками
                target = min(self.buffer_limit, 2 * s.writers * s.batch_size)
                # Дозаповнюємо буфер один раз за ітерацію і повертаємось до перевірки налаштувань
                # (якщо записувачі встигають за генерацією, безумовний цикл тут ніколи б не завершився)
                for _ in range(max(1, (target - self.memory_pending) // s.batch_size)):
                    if self.memory_pending + s.batch_size > target and self.memory_pending > 0:
                        break
                    self._enqueue(s.batch_size, s.batch_size)
                    await asyncio.sleep(0)  # генерація займає CPU — не блокуємо HTTP-запити
                self._space.clear()
                try:
                    await asyncio.wait_for(self._space.wait(), timeout=0.2)
                except asyncio.TimeoutError:
                    pass
                carry = 0.0
                last = time.monotonic()
            else:
                await asyncio.sleep(self.TICK)
                # Рахуємо за фактично минулим часом, а не за TICK: генерація пачки й планувальник
                # теж займають час, інакше реальна швидкість була б на 10–15 % нижча за задану
                now = time.monotonic()
                carry += s.docs_per_second * min(now - last, 1.0)
                last = now
                n = int(carry)
                carry -= n
                room = max(0, self.buffer_limit - self.memory_pending)
                if n > room:  # буфер повний (БД не встигає або недоступна) — пригальмовуємо джерело
                    n, carry = room, 0.0
                if n:
                    self._enqueue(n, s.batch_size)

    def accept(self, rows: List[MissionDTO]) -> None:
        """Рядки, які БД не прийняла при ручному додаванні: у ту саму чергу, що й згенеровані. Далі все як
        для них — запис по вузлах, черга вимкненого вузла, копія на диску, дописування після повернення.
        Рахуються в «згенеровано», щоб інваріант згенеровано = записано + у черзі + відкинуто тримався."""
        if not self._running or self._stopping:
            raise RuntimeError("Черга запису не працює (генератор зупинено) — місію не збережено")
        batch = _Batch(list(rows))
        self._persist(batch, batch.rows)
        self._queue.append(batch)
        self._queued_rows += len(rows)
        self.generated += len(rows)
        self._work.set()

    def _enqueue(self, n: int, batch_size: int) -> None:
        if self._stopping:   # зупинка почалась, поки продюсер чекав
            return
        # Дозаповнюємо останню пачку, якщо записувачі її ще не взяли (менше дрібних пачок)
        if self._queue and len(self._queue[-1].rows) < batch_size and not self._queue[-1].restored:
            last = self._queue[-1]
            add = min(n, batch_size - len(last.rows))
            rows = self._random_rows(add)
            last.rows.extend(rows)
            self._persist(last, rows)
            self._queued_rows += add
            self.generated += add
            n -= add
        while n > 0:
            k = min(n, batch_size)
            batch = _Batch(self._random_rows(k))
            self._persist(batch, batch.rows)
            self._queue.append(batch)
            self._queued_rows += k
            self.generated += k
            n -= k
        self._work.set()

    async def _next_batch(self, idx: int) -> Optional[_Batch]:
        while not self._queue:
            if idx >= self._s.writers:
                return None
            self._work.clear()
            try:
                await asyncio.wait_for(self._work.wait(), timeout=0.5)
            except asyncio.TimeoutError:
                pass
        batch = self._queue.popleft()
        self._queued_rows -= len(batch.rows)
        self._in_flight_rows += len(batch.rows)
        self._space.set()
        return batch

    async def _writer(self, idx: int) -> None:
        while idx < self._s.writers:   # зайві записувачі завершуються після зменшення writers
            batch = await self._next_batch(idx)
            if batch is None:
                return
            batch.unresolved = len(batch.rows)
            try:
                await self._write_batch(idx, batch)
            finally:
                self._in_flight_rows -= batch.unresolved
                batch.unresolved = 0

    def _backoff(self, attempts: int) -> float:
        """Пауза перед повтором: 0,5 → 1 → 2 → 4 → 5 с (не більше retry_max_s) з випадковою складовою
        (jitter, 50–100 % паузи). Без неї записувачі й черги вузлів, що впали разом, повторювали б
        запис синхронно й після повернення вузла били б у нього одночасно."""
        base = min(self._retry_max_s, 0.5 * 2 ** min(attempts - 1, 4))
        return base * random.uniform(0.5, 1.0)

    async def _write_batch(self, idx: int, batch: _Batch) -> None:
        groups = await self._split_by_node(idx, batch)
        batch.outstanding = len(groups)
        # Частини пишуться паралельно: повільний чи недоступний вузол не затримує інші
        await asyncio.gather(*(self._write_group(node, _Group(rows, batch, node)) for node, rows in groups.items()))

    async def _split_by_node(self, idx: int, batch: _Batch) -> Dict[str, List[MissionDTO]]:
        if self._router is None:
            return {ALL_NODES: batch.rows}
        while True:
            try:
                nodes = await self._router.nodes_for([m.id for m in batch.rows])
            except Exception as e:  # noqa: BLE001 — координатор недоступний: повторюємо пачку цілком
                batch.attempts += 1
                self._record_error(e)
                if idx not in self._failing and not self._failing:
                    self._retrying_since = time.monotonic()
                    self._retrying_since_iso = self._last_error_at
                    self.on_event("warn", f"Не вдається визначити вузли для запису (координатор недоступний?) — "
                                          f"пачки тримаються в буфері й повторюються. Помилка: {self._last_error}")
                    log.warning("Генератор: координатор не відповідає, запис призупинено: %s", self._last_error)
                self._failing.add(idx)
                await asyncio.sleep(self._backoff(batch.attempts))
                continue
            if idx in self._failing:
                self._failing.discard(idx)
                if not self._failing:
                    down = time.monotonic() - (self._retrying_since or time.monotonic())
                    if not self._parked:
                        self._retrying_since = self._retrying_since_iso = None
                    self.on_event("ok", f"Координатор знову відповідає: запис відновлено через {down:.0f} с")
            groups: Dict[str, List[MissionDTO]] = {}
            for m, node in zip(batch.rows, nodes):
                groups.setdefault(node, []).append(m)
            self._nodes_seen.update(groups)
            return groups

    async def _write_group(self, node: str, group: _Group) -> None:
        if node in self._parked:   # вузол уже не приймав запис — не чекаємо на ньому, у чергу
            self._park(node, group, None)
            return
        await self._gate.wait()
        self._active += 1
        try:
            timing = await self._cmd.ingest(group.rows, idempotent=group.batch.restored,
                                            index=self._s.index_search, restored=group.batch.restored)
        except Exception as e:  # noqa: BLE001 — будь-яка помилка запису: частина йде в чергу вузла
            error: Optional[Exception] = e
        else:
            error = None
        finally:
            self._active -= 1
        if error is None:
            self._resolve(group)
            self._written([group], timing)
            if log.isEnabledFor(logging.DEBUG):
                log.debug("Пачка → %s: %d рядків за %.0f мс", node, len(group.rows), timing.sql_ms)
        else:
            self._record_error(error)
            self._park(node, group, error)

    def _resolve(self, group: _Group) -> None:
        """Рядки частини вже не «в обробці»: записані або передані в чергу вузла."""
        n = len(group.rows)
        self._in_flight_rows -= n
        group.batch.unresolved -= n

    def _record_error(self, e: Exception) -> None:
        self.failed_attempts += 1
        self._last_error = f"{type(e).__name__}: {str(e)[:300]}"
        self._last_error_at = now_iso()

    def _park(self, node: str, group: _Group, error: Optional[Exception]) -> None:
        self._resolve(group)
        first = node not in self._parked
        self._ensure_parked(node)
        self._parked[node].append(group)
        self._parked_rows[node] += len(group.rows)
        if not first:
            return
        if node == ALL_NODES:
            self.on_event("warn", f"Запис у БД не вдається — пачки тримаються в буфері й повторюються. "
                                  f"Помилка: {self._last_error}")
        else:
            self.on_event("warn", f"Вузол {node} не приймає запис — його рядки чекають у черзі й "
                                  f"повторюються, інші вузли пишуть далі. Помилка: {self._last_error}")
        log.warning("Генератор: %s не приймає запис, %d рядків у черзі: %s", node, len(group.rows), self._last_error)

    def _ensure_parked(self, node: str) -> None:
        """Вузол «припарковано»: нові рядки вузла йдуть у його чергу, окремий цикл дописує все, що чекає вузла."""
        if node in self._parked:
            return
        self._parked[node] = deque()
        self._parked_rows[node] = 0
        self._parked_since[node] = time.monotonic()
        if self._retrying_since is None:
            self._retrying_since = time.monotonic()
            self._retrying_since_iso = self._last_error_at or now_iso()
        self._drainers[node] = asyncio.create_task(self._drain(node))

    def _lock(self, node: str) -> asyncio.Lock:
        """Одна операція з чергою вузла за раз: дописування черги або дія адміністратора."""
        lock = self._node_locks.get(node)
        if lock is None:
            lock = self._node_locks[node] = asyncio.Lock()
        return lock

    def _waiting_for(self, node: str) -> bool:
        return bool(self._parked.get(node)) or bool(self._spilled_rows.get(node)) or bool(self._staged_rows.get(node))

    async def _drain(self, node: str) -> None:
        """Повторює запис черги вузла, поки він не прийме; потім дописує все, що чекає цього вузла:
        чергу в пам'яті, вивантажене на диск і перенесене в missions_overflow (усе ідемпотентно)."""
        attempts, written = 1, 0
        while self._waiting_for(node):
            await asyncio.sleep(self._backoff(attempts) if attempts else 0)
            await self._gate.wait()
            async with self._lock(node):
                if node not in self._parked:     # чергу очищено, поки чекали
                    return
                self._active += 1
                try:
                    n = await self._drain_step(node)
                except Exception as e:  # noqa: BLE001 — вузол ще не приймає: повтор із паузою
                    attempts += 1
                    self._record_error(e)
                    continue
                finally:
                    self._active -= 1
            attempts = 0
            written += n
        # Більше нічого не чекає (між перевіркою й видаленням немає await — нові частини сюди не потраплять)
        self._unpark(node, written)

    async def _drain_step(self, node: str) -> int:
        queue = self._parked[node]
        if queue:
            # Сусідні частини об'єднуються до batch_size рядків — менше запитів після довгої відмови
            take = [queue[0]]
            n = len(queue[0].rows)
            for g in itertools.islice(queue, 1, None):
                if g.batch.restored != take[0].batch.restored or n + len(g.rows) > self._s.batch_size:
                    break
                take.append(g)
                n += len(g.rows)
            rows = [m for g in take for m in g.rows]
            timing = await self._cmd.ingest(rows, idempotent=True, index=self._s.index_search,
                                            restored=take[0].batch.restored)
            for _ in take:
                queue.popleft()
            self._parked_rows[node] -= n
            self._written(take, timing)
            return n
        if self._spilled_rows.get(node):
            key, n = self._spilled[node][0]
            rows = await asyncio.to_thread(self._spill.load, node, key)
            # restored=True: у лічильник рядків ідуть лише справді додані (повтор після обриву — без дублікатів)
            timing = await self._cmd.ingest(rows, idempotent=True, index=self._s.index_search, restored=True)
            self._spilled[node].popleft()
            self._spilled_rows[node] -= n
            self._written_rows(node, rows, timing)
            try:
                self._spill.remove(node, key)
            except OSError as e:   # файл лишиться й буде повторений після перезапуску — без дублікатів
                log.warning("Не вдалося видалити вивантажений файл %s: %s", key, e)
            return n
        holder, rows = await self._staging.take(node, self._s.batch_size)
        if not rows:            # лічильник застарів (напр. рядки перенесено до перезапуску)
            self._staged_rows[node] = 0
            return 0
        timing = await self._cmd.ingest(rows, idempotent=True, index=self._s.index_search, restored=True)
        await self._staging.remove(holder, [m.id for m in rows])
        self._staged_rows[node] = max(0, self._staged_rows[node] - len(rows))
        self._written_rows(node, rows, timing)
        return len(rows)

    def _unpark(self, node: str, written: int, cleared: int = 0) -> None:
        del self._parked[node], self._parked_rows[node]
        self._drainers.pop(node, None)
        self._spilled.pop(node, None)
        self._spilled_rows.pop(node, None)
        self._staged_rows.pop(node, None)
        down = time.monotonic() - self._parked_since.pop(node)
        if cleared:
            self.on_event("warn", f"Чергу вузла {node} очищено адміністратором: відкинуто "
                                  f"{cleared:,} рядків".replace(",", " "))
        elif node == ALL_NODES:
            self.on_event("ok", f"Запис відновлено через {down:.0f} с; у буфері лишилось "
                                f"{self.pending:,} рядків — дописуються".replace(",", " "))
        else:
            rows = f"{written:,}".replace(",", " ")
            self.on_event("ok", f"Вузол {node} знову приймає запис: {rows} рядків із черги дописано, "
                                f"відмова тривала {down:.0f} с")
        log.info("Генератор: черга %s завершена (дописано %d, відкинуто %d, %.0f с)", node, written, cleared, down)
        if not self._parked and not self._failing:
            self._retrying_since = self._retrying_since_iso = None

    def _written_rows(self, node: str, rows: List[MissionDTO], timing) -> None:
        """Записано рядки, що чекали вузла на диску чи в missions_overflow (їх уже немає в пачках буфера)."""
        self.inserted += len(rows)
        self.inserted_by_node[node] = self.inserted_by_node.get(node, 0) + len(rows)
        self._ids.add([m.id for m in rows])
        self.sql_ms_sum += timing.sql_ms
        self.sql_batches += 1
        self.batch_latencies.append((time.monotonic(), timing.sql_ms))
        if timing.es_ms is not None:
            self.es_ms_sum += timing.es_ms
            self.es_batches += 1

    # ---------- Переповнення черги: сповіщення адміністратору й три дії ----------
    WARN_AT = 0.8       # частка buffer_limit: сповіщення «черга заповнюється»
    FULL_AT = 0.98      # «черга повна»: джерело вже пригальмовано
    CLEAR_AT = 0.6      # сповіщення знімається лише нижче цієї частки — без «мигання» біля 80 %
    AUTO_EVERY_S = 5.0  # автоматична дія (політика disk / redistribute) — не частіше

    def _overflow_node(self) -> Tuple[Optional[str], int]:
        if not self._parked_rows:
            return None, 0
        node = max(self._parked_rows, key=lambda n: self._parked_rows[n])
        return node, self._parked_rows[node]

    def _actions_for(self, node: Optional[str]) -> List[str]:
        if node is None or node not in self._parked:
            return []
        out = ["clear"]
        if self._spill is not None:
            out.append("disk")
        if self._staging is not None and node != ALL_NODES:
            out.append("redistribute")
        return out

    def _check_overflow(self) -> None:
        used, limit = self.memory_pending, self.buffer_limit
        level = "full" if used >= limit * self.FULL_AT else "warning" if used >= limit * self.WARN_AT else None
        if level is None and self._overflow_level is not None and used >= limit * self.CLEAR_AT:
            level = "warning"
        prev = self._overflow_level
        if level != prev:
            node, rows = self._overflow_node()
            where = (f": вузол {node} не приймає запис, у його черзі {_n(rows)} рядків" if node
                     else ": координатор недоступний або БД не встигає за джерелом")
            if level is None:
                self.on_event("ok", "Черга звільнилась — переповнення немає")
                self._overflow_since = self._overflow_since_iso = None
                self._overflow_full_told = False
            elif level == "warning" and prev is None:
                self.on_event("warn", f"Черга заповнена на {used * 100 // limit} %{where}. Можна очистити чергу "
                                      f"вузла, вивантажити її на диск або перерозподілити на інші вузли")
                log.warning("Черга генератора заповнена на %d %%%s", used * 100 // limit, where)
            elif level == "full" and not self._overflow_full_told:   # раз за епізод
                self._overflow_full_told = True
                self.on_event("warn", f"Черга повна ({_n(used)} з {_n(limit)} рядків){where}. Джерело пригальмовано "
                                      f"(backpressure). Потрібне рішення адміністратора: очистити чергу, "
                                      f"вивантажити на диск або перерозподілити на інші вузли")
                log.error("Черга генератора повна: %d з %d рядків%s", used, limit, where)
            if level is not None and self._overflow_since is None:
                self._overflow_since, self._overflow_since_iso = time.monotonic(), now_iso()
            self._overflow_level = level
        policy = self._s.overflow_policy
        if level == "full" and policy != "alert" and (self._auto_task is None or self._auto_task.done()) \
                and time.monotonic() - self._auto_at >= self.AUTO_EVERY_S:
            node, _ = self._overflow_node()
            action = "disk" if policy == "disk" else "redistribute"
            if node is not None and action in self._actions_for(node):
                self._auto_at = time.monotonic()
                self._auto_task = asyncio.create_task(self._auto_action(action, node))

    async def _auto_action(self, action: str, node: str) -> None:
        try:
            res = await self.overflow_action(action, node)
            self.on_event("info", f"Автоматично (політика «{self._s.overflow_policy}»): {res.message}")
        except Exception as e:  # noqa: BLE001 — лишаються backpressure і сповіщення
            self.on_event("warn", f"Автоматична дія «{action}» для {node} не вдалася: {e}")

    def _overflow_status(self) -> Optional[OverflowAlertDTO]:
        if self._overflow_level is None:
            return None
        node, rows = self._overflow_node()
        return OverflowAlertDTO(level=self._overflow_level, used=self.memory_pending, limit=self.buffer_limit,
                                since=self._overflow_since_iso or now_iso(), node=node, node_rows=rows,
                                actions=self._actions_for(node))

    async def overflow_action(self, action: str, node: str, confirm: bool = False) -> OverflowActionResultDTO:
        """Рішення адміністратора щодо черги вузла, який не приймає запис:
        clear — відкинути все, що чекає цього вузла в пам'яті й на диску, назавжди; потрібне confirm;
        disk — перенести чергу з пам'яті у файли: інші вузли знову пишуть на повній швидкості, а рядки
               дописуються з диска, коли вузол повернеться;
        redistribute — перенести чергу в missions_overflow на інших воркерах (див. overflow_staging.py)."""
        if node not in self._parked:
            raise LookupError(f"Черги вузла {node} немає — він приймає запис")
        if action not in self._actions_for(node):
            raise ValueError(f"Дія «{action}» для {node} недоступна (немає теки на диску або інших вузлів)")
        if action == "clear" and not confirm:
            raise PermissionError("Очищення черги відкидає рядки назавжди — підтвердьте (confirm=true)")
        async with self._lock(node):
            if node not in self._parked:     # поки чекали, вузол повернувся й чергу дописано
                raise LookupError(f"Черги вузла {node} вже немає — її дописано")
            groups = list(self._parked[node])
            rows = [m for g in groups for m in g.rows]
            if action == "clear":
                return self._clear(node, groups, rows)
            if not rows:
                raise LookupError(f"У пам'яті немає рядків вузла {node}")
            if action == "disk":
                key = await asyncio.to_thread(self._spill.save, node, rows)
                self._spilled.setdefault(node, deque()).append((key, len(rows)))
                self._spilled_rows[node] = self._spilled_rows.get(node, 0) + len(rows)
                msg = (f"Чергу вузла {node} вивантажено на диск: {_n(len(rows))} рядків. Пам'ять звільнено — інші "
                       f"вузли пишуть далі; рядки допишуться з диска, коли вузол повернеться")
            else:
                holder = await self._staging.stage(node, rows)
                if self._s.index_search:
                    await self._cmd.index_only(rows)    # пошук знаходить їх уже зараз
                self._staged_rows[node] = self._staged_rows.get(node, 0) + len(rows)
                msg = (f"Чергу вузла {node} перенесено на {holder} (missions_overflow): {_n(len(rows))} рядків. "
                       f"Пошук їх знаходить; у свій шард вони перейдуть, коли вузол повернеться")
            self._release(node, groups)
        self.on_event("info", msg)
        log.warning("Генератор: %s", msg)
        return OverflowActionResultDTO(action=action, node=node, rows=len(rows), message=msg)

    def _release(self, node: str, groups: List[_Group]) -> None:
        """Частини більше не в пам'яті (на диску, в missions_overflow або відкинуті): копії пачок, усі
        частини яких оброблено, видаляються з буфера на диску."""
        q = self._parked[node]
        for g in groups:
            q.popleft()
            self._parked_rows[node] -= len(g.rows)
            g.batch.outstanding -= 1
            if g.batch.outstanding == 0:
                self._forget(g.batch)
        if self._space is not None:
            self._space.set()

    def _clear(self, node: str, groups: List[_Group], rows: List[MissionDTO]) -> OverflowActionResultDTO:
        self._release(node, groups)
        n = len(rows)
        for key, k in self._spilled.get(node, ()):
            try:
                self._spill.remove(node, key)
            except OSError as e:
                log.warning("Не вдалося видалити вивантажений файл %s: %s", key, e)
            n += k
        self._spilled.pop(node, None)
        self._spilled_rows.pop(node, None)
        self.discarded += n
        msg = f"Чергу вузла {node} очищено: відкинуто {n:,} рядків".replace(",", " ")
        log.warning("Генератор: %s (рішення адміністратора)", msg)
        if not self._staged_rows.get(node):
            task = self._drainers.get(node)
            if task is not None:
                task.cancel()
            self._unpark(node, 0, cleared=n)
        else:
            self.on_event("warn", msg + "; рядки, перенесені в missions_overflow, лишаються й допишуться")
        return OverflowActionResultDTO(action="clear", node=node, rows=n, message=msg)

    async def _recover_overflow(self) -> None:
        """Після перезапуску: рядки, вивантажені попереднім запуском на диск або в missions_overflow."""
        if self._spill is not None:
            try:
                files = self._spill.list()
            except OSError as e:
                files = []
                self.on_event("warn", f"Не вдалося прочитати вивантажені на диск черги: {e}")
            for node, key, n in files:
                self._ensure_parked(node)
                self._spilled.setdefault(node, deque()).append((key, n))
                self._spilled_rows[node] = self._spilled_rows.get(node, 0) + n
                self.generated += n
            if files:
                total = f"{sum(f[2] for f in files):,}".replace(",", " ")
                self.on_event("ok", f"Після перезапуску знайдено {total} рядків, вивантажених на диск — дописуються")
        if self._staging is None:
            return
        while True:
            try:
                counts = await self._staging.counts()
                break
            except Exception as e:  # noqa: BLE001 — воркери ще стартують
                log.info("missions_overflow поки недоступна (%s) — повторимо за 10 с", type(e).__name__)
                await asyncio.sleep(10)
        for node, n in counts.items():
            if n and not self._staged_rows.get(node):
                self._ensure_parked(node)
                self._staged_rows[node] = n
                self.generated += n
        if any(counts.values()):
            total = f"{sum(counts.values()):,}".replace(",", " ")
            self.on_event("ok", f"У missions_overflow на воркерах чекають {total} рядків — перейдуть у свої шарди")

    def _written(self, groups: List[_Group], timing) -> None:
        for g in groups:
            self.inserted += len(g.rows)
            self.inserted_by_node[g.node] = self.inserted_by_node.get(g.node, 0) + len(g.rows)
            self._ids.add([m.id for m in g.rows])
            g.batch.outstanding -= 1
            if g.batch.outstanding == 0:   # усі частини пачки записані — копія на диску більше не потрібна
                self._forget(g.batch)
        self.sql_ms_sum += timing.sql_ms
        self.sql_batches += 1
        self.batch_latencies.append((time.monotonic(), timing.sql_ms))
        if timing.es_ms is not None:
            self.es_ms_sum += timing.es_ms
            self.es_batches += 1

    async def _modifier_loop(self) -> None:
        """Бонус: запити на модифікацію під навантаженням."""
        carry_u = carry_d = 0.0
        last_bulk = time.monotonic()
        while True:
            await asyncio.sleep(self.MOD_TICK)
            if self._stopping:
                continue
            s = self._s
            carry_u += s.updates_per_second * self.MOD_TICK
            carry_d += s.deletes_per_second * self.MOD_TICK
            nu, nd = int(carry_u), int(carry_d)
            carry_u -= nu
            carry_d -= nd
            if self._hold_deletes:   # іде точний підрахунок — DELETE пропускаємо (вставки тривають)
                nd = 0
            due_bulk = s.bulk_update_every_s and time.monotonic() - last_bulk >= s.bulk_update_every_s
            if not (nu or nd or due_bulk):
                continue
            await self._gate.wait()
            self._active += 1
            try:
                if nu:
                    ids = self._ids.sample(nu)
                    self.updated += await self._cmd.update_status(ids, random.choice(_STATUSES),
                                                                  index=s.index_search)
                if nd:
                    ids = self._ids.sample(nd, remove=True)
                    self.deleted += await self._cmd.delete_ids(ids, index=s.index_search)
                if due_bulk:
                    last_bulk = time.monotonic()
                    # «Важкий» UPDATE без ключа розподілу: координатор розсилає його на всі шарди
                    flt = MissionFilter(body=random.choice(_BODIES),
                                        year_from=(y := random.randint(1960, 2030)), year_to=y)
                    n = await self._cmd.update_status_by_filter(flt, random.choice(_STATUSES),
                                                                index=s.index_search)
                    self.bulk_updates += 1
                    log.info("Масове оновлення (%s, %s): %d рядків", flt.body, flt.year_from, n)
            except Exception as e:  # noqa: BLE001 — модифікації синтетичні, їх не повторюємо
                log.warning("Генератор: модифікація не вдалася: %s", e)
            finally:
                self._active -= 1

    # ---------- Дані ----------
    @staticmethod
    def _random_report(kind: str, body: str) -> str:
        parts = [random.choice(_OPENINGS), random.choice(_FINDINGS), random.choice(_CLOSINGS)]
        text = " ".join(p for p in parts if p)
        return text.format(kind=_KINDS.get(kind, "spacecraft"), body=body.capitalize(),
                           thing=random.choice(_THINGS))

    @staticmethod
    def _random_crew() -> List[CrewAssignmentDTO]:
        ids = random.sample(_ASTRONAUT_IDS, random.randint(1, 4))
        return [CrewAssignmentDTO.model_construct(astronaut_id=a, role="командир" if i == 0 else random.choice(_CREW_ROLES))
                for i, a in enumerate(ids)]

    @classmethod
    def _random_rows(cls, n: int) -> List[MissionDTO]:
        out = []
        for _ in range(n):
            typ = random.choice(_TYPES)
            body = random.choice(_BODIES)
            # model_construct без валідації: на десятках тисяч рядків/с валідація помітно їсть CPU,
            # а значення тут і так коректні
            out.append(MissionDTO.model_construct(
                id=str(uuid.uuid4()), name=f"Gen-{random.randint(1, 10**6)}", type=typ,
                status=random.choice(_STATUSES), agency_id=random.choice(_AGENCIES),
                celestial_body_id=body, launch_year=random.randint(1960, 2030), description="",
                report=cls._random_report(typ, body), crew=cls._random_crew() if typ == "CREWED" else []))
        return out

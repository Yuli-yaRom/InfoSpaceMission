"""Фонове («тіньове») читання з основної БД: навантаження на читання, поки генератор пише.

Повзунок задає, скільки читань на секунду запускати; статус показує, скільки читань виконується зараз.
Види читань — те, що робить користувач:
  mission   — місія за id (точковий запит, Citus — рівно в один шард);
  details   — картка місії: місія + довідники + екіпаж з астронавтами (той самий шард + reference table);
  astronaut — сторінка місій астронавта (JOIN mission_crew ⋈ missions на всіх шардах, по 10 рядків з шарду).
id місій — справжні, випадкові по всій таблиці (MissionRepositoryPort.sample_ids, TABLESAMPLE).

Повтори: частина запитів навмисно повторює недавні (як популярні сторінки), але загальна частка
повторів не перевищує repeat_ratio (≤ 20 % за вимогою): повтор запускається, лише якщо й після нього
частка лишиться в межах. Повтором вважається будь-який запит, що вже виконувався, — і випадковий збіг теж.

Якщо одночасно вже виконується max_in_flight читань (БД не встигає), нові пропускаються, а не
накопичуються: фонове навантаження не повинно рости без меж і заважати запису.

З БД цей клас працює в окремому процесі ОС (adapters/outbound/reader_process.py) зі своїми з'єднаннями;
без БД (тести, адаптери в пам'яті) — у процесі застосунку.
"""
import asyncio
import logging
import random
import time
from collections import Counter, deque
from typing import Deque, List, Optional, Set, Tuple

from application.mission_ports import AstronautRepositoryPort, MissionRepositoryPort, ShadowReadUseCase
from domain.mission_dtos import ShadowReadSettingsDTO, ShadowReadSettingsPatch, ShadowReadStatusDTO

log = logging.getLogger(__name__)

Key = Tuple  # ("mission", id) | ("details", id) | ("astronaut", astronaut_id, offset)
KINDS = (("mission", 0.5), ("details", 0.3), ("astronaut", 0.2))


class ShadowReader(ShadowReadUseCase):
    TICK = 0.01               # дрібний тік: читання запускаються рівномірно, а не пачками раз на тік
    WINDOW = 10.0              # секунд для фактичної швидкості й затримки
    LOG_EVERY = 10.0
    POOL_LOW = 500             # менше id у запасі — підвантажити ще
    SAMPLE = 2000
    RECENT = 5000              # з яких запитів вибираються повтори
    MAX_SEEN = 2_000_000       # пам'ять про виконані запити (далі — забуваємо й починаємо заново)
    PAGE = 10
    # Перші 20 сторінок профілю, як гортає користувач. Глибші сторінки дорогі через OFFSET: сторінка 200
    # (OFFSET 1990) — ~0,7 с, бо кожен шард читає ~2000 рядків (замір на 190 млн рядків)
    ASTRONAUT_PAGES = 20

    def __init__(self, repo: MissionRepositoryPort, astronauts: AstronautRepositoryPort,
                 settings: Optional[ShadowReadSettingsDTO] = None):
        self._repo = repo
        self._astronauts = astronauts
        self._s = settings or ShadowReadSettingsDTO()
        self._ids: List[str] = []
        self._refill: Optional[asyncio.Task] = None
        self._astronaut_ids: List[str] = []
        self._seen: Set[Key] = set()
        self._recent: Deque[Key] = deque(maxlen=self.RECENT)
        self._tasks: Set[asyncio.Task] = set()
        self.in_flight = 0
        self.issued = 0
        self.issued_repeats = 0
        self.completed = 0
        self.errors = 0
        self.skipped = 0
        self.repeats = 0
        self.by_kind: Counter = Counter()
        self._last_error: Optional[str] = None
        self._window: Deque[Tuple[float, float, bool]] = deque()   # (monotonic, ms, ok)
        self._log_at = time.monotonic()
        self._log_completed = 0
        self._started: Optional[float] = None   # перше читання: до заповнення вікна швидкість ділиться на менший час

    # ---------- ShadowReadUseCase ----------
    def settings(self) -> ShadowReadSettingsDTO:
        return self._s

    def update(self, patch: ShadowReadSettingsPatch) -> ShadowReadStatusDTO:
        self._s = self._s.model_copy(update=patch.model_dump(exclude_none=True))
        log.info("Фонове читання: %d читань/с, до %d одночасно, повторів до %.0f %%",
                 self._s.reads_per_second, self._s.max_in_flight, self._s.repeat_ratio * 100)
        return self.status()

    def status(self) -> ShadowReadStatusDTO:
        now = time.monotonic()
        self._prune(now)
        ok_ms = sorted(ms for _, ms, ok in self._window if ok)
        return ShadowReadStatusDTO(
            settings=self._s, in_flight=self.in_flight, completed=self.completed, errors=self.errors,
            skipped=self.skipped, repeats=self.repeats,
            repeat_pct=round(100 * self.repeats / self.completed, 1) if self.completed else 0.0,
            reads_per_second=round(len(self._window) / self._span(now), 1),
            latency_avg_ms=round(sum(ok_ms) / len(ok_ms), 1) if ok_ms else None,
            latency_p95_ms=round(ok_ms[min(len(ok_ms) - 1, int(len(ok_ms) * 0.95))], 1) if ok_ms else None,
            by_kind=dict(self.by_kind), last_error=self._last_error)

    # ---------- Робочий цикл ----------
    async def run(self) -> None:
        carry, last = 0.0, time.monotonic()
        try:
            while True:
                await asyncio.sleep(self.TICK)
                now = time.monotonic()
                rate = self._s.reads_per_second
                due = rate * (now - last)
                if due > rate:
                    # Цикл відстав більше ніж на секунду (процес зайнятий) — надолужувати не будемо, але
                    # невиконані читання чесно рахуємо пропущеними, а не губимо мовчки
                    self.skipped += int(due - rate)
                    due = float(rate)
                carry = carry + due if rate else 0.0
                last = now
                n = int(carry)
                carry -= n
                for _ in range(n):
                    self._launch()
                    # Дати вже завершеним читанням звільнити місце: ліміт max_in_flight має обмежувати
                    # одночасні читання в БД, а не кількість запущених за один тік
                    await asyncio.sleep(0)
                self._log_stats(now)
        finally:
            for t in list(self._tasks):
                t.cancel()

    def _launch(self) -> None:
        if self.in_flight >= self._s.max_in_flight:
            self.skipped += 1
            return
        key = self._choose()
        if key is None:          # ні свіжого запиту (БД порожня / id ще не підвантажено), ні дозволеного повтору
            self.skipped += 1
            return
        self.issued += 1
        repeat = key in self._seen
        if repeat:
            self.issued_repeats += 1
        else:
            if len(self._seen) >= self.MAX_SEEN:
                self._seen.clear()
            self._seen.add(key)
            self._recent.append(key)
        if self._started is None:
            self._started = time.monotonic()
        self.in_flight += 1      # одразу, а не в задачі: наступний _launch цього ж тіку вже бачить ліміт
        task = asyncio.create_task(self._read(key, repeat))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _repeat_allowed(self) -> bool:
        return bool(self._recent) and (self.issued_repeats + 1) <= self._s.repeat_ratio * (self.issued + 1)

    def _choose(self) -> Optional[Key]:
        if random.random() < self._s.repeat_ratio and self._repeat_allowed():
            return random.choice(self._recent)
        kinds = [k for k, _ in KINDS]
        weights = [w for _, w in KINDS]
        for _ in range(4):
            key = self._fresh(random.choices(kinds, weights)[0])
            if key is not None and key not in self._seen:
                return key
        return random.choice(self._recent) if self._repeat_allowed() else None

    def _fresh(self, kind: str) -> Optional[Key]:
        if kind == "astronaut":
            if not self._astronaut_ids:
                self._start_refill()
                return None
            return ("astronaut", random.choice(self._astronaut_ids), random.randrange(self.ASTRONAUT_PAGES) * self.PAGE)
        if len(self._ids) < self.POOL_LOW:
            self._start_refill()
        return (kind, self._ids.pop()) if self._ids else None

    def _start_refill(self) -> None:
        if self._refill is None or self._refill.done():
            self._refill = asyncio.create_task(self._load_ids())

    async def _load_ids(self) -> None:
        try:
            if not self._astronaut_ids:
                self._astronaut_ids = [a.id for a in await self._astronauts.list_all()]
            ids = await self._repo.sample_ids(self.SAMPLE)
            random.shuffle(ids)
            self._ids.extend(ids)
            self.by_kind["sample"] += 1
        except Exception as e:  # noqa: BLE001 — напр. воркер недоступний: працюємо з тим, що в запасі
            self._last_error = f"вибірка id: {type(e).__name__}: {str(e)[:200]}"
            await asyncio.sleep(1)

    async def _read(self, key: Key, repeat: bool) -> None:
        start = time.perf_counter()
        ok = True
        try:
            kind = key[0]
            if kind == "mission":
                await self._repo.find_by_id(key[1])
            elif kind == "details":
                await self._repo.find_details(key[1])
            else:
                await self._astronauts.missions_of(key[1], self.PAGE, key[2])
        except Exception as e:  # noqa: BLE001
            ok = False
            self.errors += 1
            self._last_error = f"{key[0]}: {type(e).__name__}: {str(e)[:200]}"
        finally:
            ms = (time.perf_counter() - start) * 1000
            self.in_flight -= 1
            self.completed += 1
            self.repeats += repeat
            self.by_kind[key[0]] += 1
            self._window.append((time.monotonic(), ms, ok))
            if log.isEnabledFor(logging.DEBUG):
                log.debug("Читання %s за %.1f мс%s", key, ms, "" if ok else " — помилка")

    def _span(self, now: float) -> float:
        return max(0.5, min(self.WINDOW, now - (self._started or now)))

    def _prune(self, now: float) -> None:
        while self._window and self._window[0][0] < now - self.WINDOW:
            self._window.popleft()

    def _log_stats(self, now: float) -> None:
        if now - self._log_at < self.LOG_EVERY:
            return
        done = self.completed - self._log_completed
        dt = now - self._log_at
        self._log_at, self._log_completed = now, self.completed
        if not done and not self._s.reads_per_second:
            return
        st = self.status()
        log.info("Фонове читання: %d за %.0f с (%.0f/с), зараз виконується %d, повторів %.1f %%, "
                 "затримка avg %s / p95 %s мс, помилок %d, пропущено %d", done, dt, done / dt, st.in_flight,
                 st.repeat_pct, st.latency_avg_ms, st.latency_p95_ms, st.errors, st.skipped)

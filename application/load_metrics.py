"""Вимірювання швидкості запису: часовий ряд кожні INTERVAL секунд.

Основна швидкість береться з лічильників генератора (рядки, підтверджені БД), а не з різниці count(*):
так замір не навантажує кластер і не залежить від того, чи доступні всі вузли.
Контрольна — від самої БД: count(*) рядків із created_at за останні DB_RATE_WINDOW с (BRIN-індекс,
кілька мс). Обидві показуються поруч, тож видно, що лічильник застосунку не «малює» швидкість.
Розмір БД (citus_total_relation_size — сума по всіх шардах) оновлюється рідше, раз на SIZE_EVERY с.
"""
import asyncio
import csv
import io
import logging
import time
from collections import deque
from datetime import datetime, timezone
from typing import Deque, Dict, List, Optional

from application.consistent_count import consistent_count
from application.mission_ports import GeneratorControlPort, MetricsUseCase, MissionRepositoryPort
from application.write_ledger import WriteLedger
from domain.mission_dtos import MetricSampleDTO, StatsDTO

log = logging.getLogger(__name__)


class MetricsRecorder(MetricsUseCase):
    INTERVAL = 1.0
    SIZE_EVERY = 15.0
    LOG_EVERY = 10.0       # рядок INFO зі статистикою запису (config/logging.yaml)
    MAX_SAMPLES = 60_000   # ~16 год при інтервалі 1 с
    DB_RATE_WINDOW = 10.0  # вікно count(*) за created_at
    DB_RATE_LAG = 5.0      # вікно закінчується стільки секунд тому: пачки, що ще комітяться, не занижують

    def __init__(self, repo: MissionRepositoryPort, generator: GeneratorControlPort, ledger: WriteLedger,
                 interval: Optional[float] = None):
        self._repo = repo
        self._gen = generator
        self._ledger = ledger
        self.interval = interval or self.INTERVAL
        self._t0 = time.monotonic()
        self._samples: Deque[MetricSampleDTO] = deque(maxlen=self.MAX_SAMPLES)
        self._prev: Optional[Dict[str, float]] = None
        self._prev_nodes: Dict[str, int] = {}
        self._prev_t: Optional[float] = None
        self.db_size: Optional[int] = None
        self._size_at = 0.0
        self._recount_lock = asyncio.Lock()
        self.counting = False
        self._log_prev: Optional[Dict[str, float]] = None
        self._log_t = 0.0
        self.db_rate: Optional[float] = None
        self.app_rate_same_window: Optional[float] = None
        self._db_rate_task: Optional[asyncio.Task] = None
        # (час, підтверджено БД) — щоб порахувати лічильник застосунку за те саме вікно, що й count(*)
        self._inserted_hist: Deque[tuple] = deque(maxlen=int(120 / self.interval) + 10)
        self._started_counters = generator.counters()

    def now_t(self) -> float:
        return round(time.monotonic() - self._t0, 3)

    # ---------- Фонова задача ----------
    async def run(self) -> None:
        while True:
            await asyncio.sleep(self.interval)
            try:
                await self.sample_once()
            except Exception:  # noqa: BLE001 — замір не має падати разом із БД
                log.exception("Не вдалося зняти метрики")

    async def refresh_size(self, force: bool = False) -> Optional[int]:
        now = time.monotonic()
        if force or now - self._size_at >= self.SIZE_EVERY:
            self._size_at = now
            try:
                self.db_size = await asyncio.wait_for(self._repo.storage_bytes(), timeout=15)
            except Exception as e:  # noqa: BLE001 — напр. вузол недоступний: лишаємо останнє значення
                log.info("Розмір БД недоступний: %s", e)
        return self.db_size

    async def refresh_db_rate(self) -> Optional[float]:
        """Швидкість запису за самою БД. Вікно (now − LAG − WINDOW, now − LAG] за годинником БД; лічильник
        застосунку береться за те саме вікно за годинником застосунку (обидва годинники — один хост)."""
        n = await asyncio.wait_for(
            self._repo.count_created_between(self.DB_RATE_LAG + self.DB_RATE_WINDOW, self.DB_RATE_LAG), timeout=10)
        if n is None:
            return None
        self.db_rate = round(n / self.DB_RATE_WINDOW, 1)
        self.app_rate_same_window = self._app_rate_between(self.DB_RATE_LAG + self.DB_RATE_WINDOW, self.DB_RATE_LAG)
        log.debug("Швидкість за БД: %d рядків за %.0f с (%.1f/с), лічильник застосунку за те саме вікно %s/с",
                  n, self.DB_RATE_WINDOW, self.db_rate, self.app_rate_same_window)
        return self.db_rate

    def _app_rate_between(self, older_s: float, newer_s: float) -> Optional[float]:
        now = time.time()

        def at(ago: float) -> Optional[float]:
            older = [v for t, v in self._inserted_hist if t <= now - ago]
            return older[-1] if older else None

        a, b = at(older_s), at(newer_s)
        return None if a is None or b is None else round((b - a) / (older_s - newer_s), 1)

    def _kick_db_rate(self) -> None:
        if self._db_rate_task is not None and not self._db_rate_task.done():
            return   # попередній замір ще йде (напр. вузол не відповідає) — не накопичуємо запити

        async def run() -> None:
            try:
                await self.refresh_db_rate()
            except Exception as e:  # noqa: BLE001 — напр. воркер вимкнено: count по всіх шардах неможливий
                self.db_rate = None
                log.debug("Швидкість за БД недоступна: %s", type(e).__name__)
        self._db_rate_task = asyncio.create_task(run())

    async def sample_once(self) -> MetricSampleDTO:
        now = time.monotonic()
        cur = self._gen.counters()
        self._inserted_hist.append((time.time(), cur["inserted"]))
        self._kick_db_rate()
        await self.refresh_size()
        if self._prev is None:
            dt, prev = None, None
        else:
            dt, prev = now - self._prev_t, self._prev

        def rate(key: str) -> float:
            return round((cur[key] - prev[key]) / dt, 1) if dt else 0.0

        def avg(sum_key: str, n_key: str) -> Optional[float]:
            if not prev:
                return None
            n = cur[n_key] - prev[n_key]
            return round((cur[sum_key] - prev[sum_key]) / n, 1) if n else None

        s = self._gen.settings()
        status = self._gen.status()
        nodes_now = self._gen.node_counters()
        # Вузол, що зараз не приймає запис, теж має бути на графіку — з нулем, а не зникати
        node_rates = {n: round((nodes_now.get(n, 0) - self._prev_nodes.get(n, 0)) / dt, 1) if dt else 0.0
                      for n in sorted(set(nodes_now) | set(status.parked))}
        sample = MetricSampleDTO(
            t=round(now - self._t0, 2), at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
            insert_rate=rate("inserted"), update_rate=rate("updated"), delete_rate=rate("deleted"),
            sql_batch_ms=avg("sql_ms_sum", "sql_batches"), es_batch_ms=avg("es_ms_sum", "es_batches"),
            pending=int(cur["pending"]), total_rows=self._ledger.total(), db_size_bytes=self.db_size,
            target_rate=None if s.max_speed else float(s.docs_per_second), state=status.state,
            generate_rate=rate("generated"), db_insert_rate=self.db_rate,
            node_rates=node_rates, node_queued=dict(status.parked))
        self._prev, self._prev_t, self._prev_nodes = cur, now, nodes_now
        if dt is not None:   # перша точка — лише база для різниць
            self._samples.append(sample)
        self._log_stats(cur, now, sample)
        return sample

    def _log_stats(self, cur: Dict[str, float], now: float, sample: MetricSampleDTO) -> None:
        """Раз на LOG_EVERY с: скільки рядків записано, оновлено, видалено і скільки чекає в буфері."""
        if self._log_prev is None:
            self._log_prev, self._log_t = cur, now
            return
        dt = now - self._log_t
        if dt < self.LOG_EVERY:
            return
        d = {k: int(cur[k] - self._log_prev[k]) for k in ("inserted", "updated", "deleted", "failed_attempts")}
        self._log_prev, self._log_t = cur, now
        if not any(d.values()) and not sample.pending:
            return   # генератор стоїть — не засмічуємо лог однаковими рядками
        log.info("Записано %d рядків за %.0f с (%.0f рядків/с), оновлено %d, видалено %d, невдалих спроб %d; "
                 "у буфері %d; стан %s; усього в БД %d", d["inserted"], dt, d["inserted"] / dt, d["updated"],
                 d["deleted"], d["failed_attempts"], sample.pending, sample.state, sample.total_rows)

    # ---------- MetricsUseCase ----------
    async def stats(self) -> StatsDTO:
        last = self._samples[-1] if self._samples else None
        cur, base = self._gen.counters(), self._started_counters
        return StatsDTO(total_documents=self._ledger.total(), counted_at=self._ledger.counted_at,
                        counting=self.counting,
                        insert_rate=last.insert_rate if last else 0.0, pending=self._gen.status().pending,
                        db_size_bytes=self.db_size, generator_state=self._gen.status().state,
                        generated_total=int(cur["generated"] - base["generated"]),
                        saved_total=int(cur["inserted"] - base["inserted"]),
                        generated_rate=last.generate_rate if last else 0.0,
                        db_insert_rate=self.db_rate, app_rate_same_window=self.app_rate_same_window,
                        db_rate_window_s=self.DB_RATE_WINDOW, db_rate_lag_s=self.DB_RATE_LAG)

    async def recount(self) -> StatsDTO:
        """Точний count(*) на момент зрізу; запис під час підрахунку не зупиняється
        (див. application/consistent_count.py)."""
        async with self._recount_lock:
            self.counting = True
            try:
                c = await consistent_count(self._repo, self._gen, self._ledger)
                self._ledger.rebase(c.rows, inserted=c.inserted, deleted=c.deleted)
            finally:
                self.counting = False
        await self.refresh_size(force=True)
        return await self.stats()

    def samples(self, since_t: Optional[float] = None) -> List[MetricSampleDTO]:
        if since_t is None:
            return list(self._samples)
        return [s for s in self._samples if s.t > since_t]

    def to_csv(self) -> str:
        buf = io.StringIO()
        fields = list(MetricSampleDTO.model_fields)
        w = csv.DictWriter(buf, fieldnames=fields)
        w.writeheader()
        for s in self._samples:
            w.writerow(s.model_dump())
        return buf.getvalue()

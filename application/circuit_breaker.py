"""Запобіжник (circuit breaker) для залежностей, без яких система працює далі: Redis і Elasticsearch.

Без нього кожен запит під час відмови заново пробує підключитися й чекає тайм-аут (секунди), і так —
тисячі разів: пошук без кешу гальмує, запис генератора чекає на індексацію, потоки забиваються.

Три стани:
  closed     — звичайна робота; помилки підряд рахуються;
  open       — після failure_threshold помилок підряд: виклики одразу отримують CircuitOpenError,
               не чекаючи тайм-ауту (fail fast) — сервіс працює без цієї залежності;
  half_open  — через open_seconds пропускаємо ОДИН пробний виклик: вдався — closed, ні — знову open.

Помилкою вважається лише відмова залежності: тайм-аут, обрив, відповідь 5xx. Відповідь 4xx (напр. 404
«документа немає») означає, що сервіс працює, — запобіжник її не рахує.
"""
import inspect
import logging
import time
from typing import Any, Callable, Dict, Iterable, List, Optional

from application.write_ledger import now_iso
from domain.mission_dtos import BreakerStatusDTO

log = logging.getLogger(__name__)

EventSink = Callable[[str, str], None]


class CircuitOpenError(RuntimeError):
    """Залежність недоступна, запобіжник відкритий — виклик не виконувався."""


def is_outage(e: BaseException) -> bool:
    """Чи означає виняток відмову залежності (а не, скажімо, «не знайдено»)."""
    if isinstance(e, CircuitOpenError):
        return False
    status = getattr(getattr(e, "meta", None), "status", None) or getattr(e, "status_code", None)
    return not (isinstance(status, int) and status < 500)


class CircuitBreaker:
    def __init__(self, name: str, failure_threshold: int = 3, open_seconds: float = 15.0,
                 is_failure: Callable[[BaseException], bool] = is_outage,
                 clock: Callable[[], float] = time.monotonic):
        self.name = name
        self.failure_threshold = failure_threshold
        self.open_seconds = open_seconds
        self._is_failure = is_failure
        self._clock = clock
        self.on_event: EventSink = lambda level, msg: None
        self.state = "closed"
        self.failures = 0            # помилок підряд у стані closed
        self.trips = 0               # скільки разів відкривався
        self.rejected = 0            # викликів, відхилених без спроби (fail fast)
        self.last_error: Optional[str] = None
        self._opened_at: Optional[float] = None
        self._opened_iso: Optional[str] = None
        self._trial = False          # пробний виклик у half_open уже йде

    # ---------- Стан ----------
    def _retry_in(self) -> float:
        if self.state != "open" or self._opened_at is None:
            return 0.0
        return max(0.0, self.open_seconds - (self._clock() - self._opened_at))

    def allow(self) -> bool:
        """Чи можна виконати виклик зараз (і якщо так — зайняти місце пробного виклику в half_open)."""
        if self.state == "open" and self._retry_in() <= 0:
            self.state = "half_open"
            log.info("Запобіжник %s: пробний виклик після %.0f с", self.name, self.open_seconds)
        if self.state == "closed":
            return True
        if self.state == "half_open" and not self._trial:
            self._trial = True
            return True
        self.rejected += 1
        return False

    def success(self) -> None:
        self._trial = False
        if self.state != "closed":
            down = self._clock() - (self._opened_at or self._clock())
            self.state = "closed"
            self._opened_at = self._opened_iso = None
            self.on_event("ok", f"{self.name} знову відповідає — запобіжник закрито (був відкритий {down:.0f} с)")
            log.info("Запобіжник %s закрито", self.name)
        self.failures = 0

    def failure(self, e: BaseException) -> None:
        self._trial = False
        self.last_error = f"{type(e).__name__}: {str(e)[:200]}"
        if self.state == "half_open":
            self._open(reopen=True)
            return
        self.failures += 1
        if self.state == "closed" and self.failures >= self.failure_threshold:
            self._open(reopen=False)

    def _open(self, reopen: bool) -> None:
        self.state = "open"
        self._opened_at = self._clock()
        if not reopen:
            self.trips += 1
            self._opened_iso = now_iso()
            self.on_event("warn", f"{self.name} не відповідає ({self.failures} помилки підряд: {self.last_error}) — "
                                  f"запобіжник відкрито: запити без нього виконуються одразу, без очікування "
                                  f"тайм-ауту; пробний запит через {self.open_seconds:.0f} с")
            log.warning("Запобіжник %s відкрито: %s", self.name, self.last_error)
        else:
            log.info("Запобіжник %s: пробний виклик не вдався (%s) — відкритий ще %.0f с",
                     self.name, self.last_error, self.open_seconds)

    def status(self) -> BreakerStatusDTO:
        # Час вийшов, але пробного виклику ще не було — показуємо half_open, стан не змінюючи
        state = "half_open" if self.state == "open" and self._retry_in() <= 0 else self.state
        return BreakerStatusDTO(name=self.name, state=state, failures=self.failures,
                                failure_threshold=self.failure_threshold, open_seconds=self.open_seconds,
                                opened_at=self._opened_iso, retry_in_s=round(self._retry_in(), 1),
                                trips=self.trips, rejected=self.rejected, last_error=self.last_error)

    # ---------- Виклик ----------
    async def call(self, fn: Callable[..., Any], *args, **kwargs) -> Any:
        if not self.allow():
            raise CircuitOpenError(f"{self.name} недоступний (запобіжник відкрито, повторна спроба через "
                                   f"{self._retry_in():.0f} с): {self.last_error or 'немає відповіді'}")
        try:
            result = await fn(*args, **kwargs)
        except Exception as e:
            if self._is_failure(e):
                self.failure(e)
            else:
                self.success()        # напр. 4xx: сервіс відповів — він живий
            raise
        except BaseException:         # скасування задачі — не відповідь сервісу, стан не змінюємо
            self._trial = False
            raise
        self.success()
        return result


class Guarded:
    """Обгортка над адаптером: кожен async-метод іде через запобіжник. Решта атрибутів — як є.
    bypass — методи без запобіжника (напр. close, init_index зі своїми повторами на старті)."""

    def __init__(self, target: Any, breaker: CircuitBreaker, bypass: Iterable[str] = ("close",)):
        self._target = target
        self._breaker = breaker
        self._bypass = set(bypass)

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._target, name)
        if name in self._bypass or not inspect.iscoroutinefunction(attr):
            return attr

        async def guarded(*args, **kwargs):
            return await self._breaker.call(attr, *args, **kwargs)
        return guarded


class BreakerRegistry:
    def __init__(self, breakers: Optional[List[CircuitBreaker]] = None):
        self._b: Dict[str, CircuitBreaker] = {b.name: b for b in breakers or []}

    def add(self, breaker: CircuitBreaker) -> CircuitBreaker:
        self._b[breaker.name] = breaker
        return breaker

    def statuses(self) -> List[BreakerStatusDTO]:
        return [b.status() for b in self._b.values()]

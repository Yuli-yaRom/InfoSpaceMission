"""Backpressure для читання з БД (bulkhead).

Без обмеження, коли запитів більше, ніж встигає БД (50+ RPS разом із записом 1000 р/с), вони ставали
в чергу на пул з'єднань: черга росла, кожен наступний чекав довше, відповіді затягувались до хвилин,
і повільно відповідали всі. Тепер одночасно виконується щонайбільше `limit` читань з БД; новий запит
чекає місця не довше `wait_s`, а далі одразу отримує 503 з `Retry-After: 1`. Прийняті запити лишаються
швидкими, зайві — відхиляються за секунду, а не висять. Пошук має власне обмеження (MissionSearchService).
"""
import asyncio
import json
import logging

log = logging.getLogger(__name__)

# GET-запити, що читають з Citus: список, картка, деталі, рекомендації, профіль астронавта
READ_PREFIXES = ("/api/missions", "/api/astronauts/")


class ReadBulkhead:
    def __init__(self, app, limit: int = 12, wait_s: float = 1.0, registry=None):
        self.app = app
        if registry is not None:
            registry.read_bulkhead = self       # для GET /api/load-shedding
        self.limit = limit
        self.wait_s = wait_s
        self._slots = asyncio.Semaphore(limit)
        self.in_flight = 0
        self.accepted = 0
        self.rejected = 0

    def snapshot(self) -> dict:
        return {"limit": self.limit, "wait_s": self.wait_s, "in_flight": self.in_flight,
                "accepted": self.accepted, "rejected": self.rejected}

    @staticmethod
    def applies(scope) -> bool:
        return (scope["type"] == "http" and scope["method"] == "GET"
                and scope["path"].startswith(READ_PREFIXES))

    async def __call__(self, scope, receive, send):
        if not self.applies(scope):
            return await self.app(scope, receive, send)
        try:
            await asyncio.wait_for(self._slots.acquire(), self.wait_s)
        except asyncio.TimeoutError:
            self.rejected += 1
            if self.rejected % 100 == 1:
                log.warning("Читання з БД відхилено: уже %d одночасних (усього відхилено %d)",
                            self.limit, self.rejected)
            body = json.dumps({"detail": f"БД перевантажена: одночасно виконується {self.limit} читань — "
                                         "спробуйте ще раз за секунду"}, ensure_ascii=False).encode()
            await send({"type": "http.response.start", "status": 503,
                        "headers": [(b"content-type", b"application/json"), (b"retry-after", b"1")]})
            await send({"type": "http.response.body", "body": body})
            return
        self.in_flight += 1
        self.accepted += 1
        try:
            await self.app(scope, receive, send)
        finally:
            self.in_flight -= 1
            self._slots.release()

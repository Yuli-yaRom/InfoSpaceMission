"""Запобіжник (circuit breaker): closed → open → half_open → closed, fail fast, 4xx не рахуються."""
import asyncio

import pytest
from fastapi.testclient import TestClient

from adapters.outbound.in_memory_mission_repository import InMemoryMissionSearch, InMemoryRecentQueries
from application.circuit_breaker import CircuitBreaker, CircuitOpenError, Guarded, is_outage
from application.mission_services import MissionSearchService
from domain.mission_dtos import MissionFilter


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


class Flaky:
    def __init__(self):
        self.down = True
        self.calls = 0

    async def ping(self):
        self.calls += 1
        if self.down:
            raise ConnectionError("connection refused")
        return "pong"

    def sync_attr(self):
        return "sync"


def _run(coro):
    return asyncio.run(coro)


def test_opens_after_threshold_and_fails_fast():
    clock, dep, events = Clock(), Flaky(), []
    br = CircuitBreaker("Redis", failure_threshold=3, open_seconds=10, clock=clock)
    br.on_event = lambda level, msg: events.append((level, msg))
    g = Guarded(dep, br)

    async def scenario():
        for _ in range(3):
            with pytest.raises(ConnectionError):
                await g.ping()
        assert br.state == "open" and dep.calls == 3
        for _ in range(100):                       # відкритий: до Redis не звертаємось узагалі
            with pytest.raises(CircuitOpenError):
                await g.ping()
        assert dep.calls == 3 and br.status().rejected == 100
    _run(scenario())
    assert events[0][0] == "warn" and "запобіжник відкрито" in events[0][1]
    assert g.sync_attr() == "sync"                 # синхронні атрибути — без запобіжника


def test_half_open_single_trial_then_close_or_reopen():
    clock, dep = Clock(), Flaky()
    br = CircuitBreaker("Elasticsearch", failure_threshold=2, open_seconds=10, clock=clock)
    g = Guarded(dep, br)

    async def scenario():
        for _ in range(2):
            with pytest.raises(ConnectionError):
                await g.ping()
        clock.t = 10.0
        assert br.status().state == "half_open"     # показуємо, але пробну спробу не займаємо
        with pytest.raises(ConnectionError):        # пробний виклик не вдався — знову open на 10 с
            await g.ping()
        assert br.state == "open" and dep.calls == 3 and br.trips == 1
        clock.t = 15.0
        with pytest.raises(CircuitOpenError):
            await g.ping()
        clock.t = 20.0
        dep.down = False
        assert br.allow() and not br.allow()          # у half_open — лише один пробний виклик
        br._trial = False
        assert await g.ping() == "pong"
        assert br.state == "closed" and br.failures == 0
    _run(scenario())


def test_client_errors_do_not_open_breaker():
    class Meta:
        status = 404

    class NotFound(Exception):
        meta = Meta()

    class Gone:
        async def get(self):
            raise NotFound("no such document")

    br = CircuitBreaker("Elasticsearch", failure_threshold=1)
    g = Guarded(Gone(), br)

    async def scenario():
        for _ in range(5):
            with pytest.raises(NotFound):
                await g.get()
    _run(scenario())
    assert br.state == "closed" and not is_outage(NotFound()) and is_outage(TimeoutError())


class _DownCache:
    def __init__(self):
        self.calls = 0

    async def get(self, key):
        self.calls += 1
        raise ConnectionError("redis down")

    async def put(self, key, page, ttl):
        self.calls += 1
        raise ConnectionError("redis down")

    async def clear(self):
        return 0


def test_search_keeps_working_without_redis_and_stops_calling_it():
    search = InMemoryMissionSearch()
    from adapters.outbound.seed_data import seed_missions
    asyncio.run(search.index_many(seed_missions()))
    br = CircuitBreaker("Redis", failure_threshold=2, open_seconds=60)
    cache = _DownCache()
    svc = MissionSearchService(search, Guarded(cache, br), Guarded(InMemoryRecentQueries(), br))

    async def scenario():
        for _ in range(10):
            res = await svc.search("Mars", MissionFilter())
            assert res.total > 0 and res.cache == "MISS"
    _run(scenario())
    assert br.state == "open" and cache.calls == 2      # далі пошук іде без звернень до Redis


def test_breakers_endpoint_and_fast_503():
    from app import create_app
    with TestClient(create_app(run_generator=False)) as c:
        names = {b["name"]: b for b in c.get("/api/cluster/breakers").json()}
        assert set(names) == {"Elasticsearch", "Redis"} and names["Redis"]["state"] == "closed"
        br = c.app.state.breakers._b["Elasticsearch"]
        br.state, br._opened_at = "open", br._clock()
        # Пошук не чекає ES: одразу йде в БД (спрощений пошук), а схожі місії без ES — одразу 503
        r = c.get("/api/search", params={"q": "Mars"})
        assert r.status_code == 200 and r.json()["source"] == "db"
        mid = c.get("/api/missions", params={"limit": 1}).json()["items"][0]["id"]
        r = c.get(f"/api/missions/{mid}/recommendations")
        assert r.status_code == 503 and "запобіжник відкрито" in r.json()["detail"]
        assert c.get("/api/cluster/breakers").json()[0]["state"] == "open"

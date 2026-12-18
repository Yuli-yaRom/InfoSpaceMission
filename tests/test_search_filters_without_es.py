"""Пошук лише за фільтрами працює з БД, коли Elasticsearch недоступний; за текстом — 503, як і раніше."""
import asyncio

import pytest
from fastapi.testclient import TestClient

from adapters.outbound.in_memory_mission_repository import InMemoryRecentQueries, InMemorySearchCache
from application.mission_services import MissionSearchService
from domain.mission_dtos import MissionDTO, MissionFilter, MissionPageDTO


class DownSearch:
    calls = 0

    async def search(self, text, flt):
        DownSearch.calls += 1
        raise ConnectionError("elasticsearch down")


def _mission(i: int) -> MissionDTO:
    return MissionDTO(id=f"m{i}", name=f"Gen-{i}", type="ROVER", status="COMPLETED", agency_id="NASA",
                      celestial_body_id="mars", launch_year=2000 + i)


def _service(fallback):
    return MissionSearchService(DownSearch(), InMemorySearchCache(), InMemoryRecentQueries(),
                                filter_fallback=fallback)


def test_filter_only_search_comes_from_db_when_es_is_down():
    seen = []

    async def fallback(flt: MissionFilter) -> MissionPageDTO:
        seen.append(flt)
        return MissionPageDTO(total=10000, total_exact=False, items=[_mission(1), _mission(2)])

    cache = InMemorySearchCache()
    svc = MissionSearchService(DownSearch(), cache, InMemoryRecentQueries(), filter_fallback=fallback)
    res = asyncio.run(svc.search("  ", MissionFilter(type="ROVER", limit=10)))
    assert res.source == "db" and res.cache == "MISS"
    assert [h.mission.id for h in res.items] == ["m1", "m2"] and res.total == 10000 and not res.total_exact
    assert seen and seen[0].type == "ROVER"
    # Результат з БД не кладемо в кеш пошуку: коли ES повернеться, відповідь має прийти з індексу
    assert asyncio.run(svc.search("", MissionFilter(type="ROVER", limit=10))).source == "db"
    assert len(seen) == 2


def test_text_search_still_fails_without_es():
    async def fallback(flt):
        raise AssertionError("пошук за текстом не має йти в БД")

    with pytest.raises(ConnectionError):
        asyncio.run(_service(fallback).search("mars rover", MissionFilter()))


def test_db_failure_too_returns_search_error():
    async def fallback(flt):
        raise OSError("db down")

    with pytest.raises(ConnectionError):
        asyncio.run(_service(fallback).search("", MissionFilter(type="ROVER")))


def test_api_filter_search_works_with_es_breaker_open():
    from app import create_app
    with TestClient(create_app(run_generator=False)) as c:
        br = c.app.state.breakers._b["Elasticsearch"]
        br.state, br._opened_at = "open", br._clock()
        r = c.get("/api/search", params={"type": "ROVER"})
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["source"] == "db"
        assert all(h["mission"]["type"] == "ROVER" for h in body["items"])
        assert c.get("/api/search", params={"q": "Mars", "type": "ROVER"}).status_code == 503


def test_search_reports_that_redis_is_down():
    from adapters.outbound.in_memory_mission_repository import InMemoryMissionSearch
    from adapters.outbound.seed_data import seed_missions

    class DownCache:
        async def get(self, key):
            raise ConnectionError("redis down")

        async def put(self, key, page, ttl):
            raise ConnectionError("redis down")

    search = InMemoryMissionSearch()
    asyncio.run(search.index_many(seed_missions()))
    svc = MissionSearchService(search, DownCache(), InMemoryRecentQueries())
    res = asyncio.run(svc.search("Mars", MissionFilter()))
    assert res.total > 0 and res.cache == "MISS" and res.cache_available is False
    ok = MissionSearchService(search, InMemorySearchCache(), InMemoryRecentQueries())
    assert asyncio.run(ok.search("Mars", MissionFilter())).cache_available is True

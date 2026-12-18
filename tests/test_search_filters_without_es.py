"""Пошук працює з БД, коли Elasticsearch недоступний: фільтри — як список місій, текст — спрощено."""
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
                                db_fallback=fallback)


def test_search_comes_from_db_when_es_is_down():
    seen = []

    async def fallback(text, flt: MissionFilter):
        seen.append((text, flt))
        return MissionPageDTO(total=10000, total_exact=False, items=[_mission(1), _mission(2)]), "з БД"

    svc = _service(fallback)
    res = asyncio.run(svc.search("  ", MissionFilter(type="ROVER", limit=10)))
    assert res.source == "db" and res.cache == "MISS" and res.note == "з БД"
    assert [h.mission.id for h in res.items] == ["m1", "m2"] and res.total == 10000 and not res.total_exact
    assert seen[0][1].type == "ROVER"
    # Результат з БД не кладемо в кеш пошуку: коли ES повернеться, відповідь має прийти з індексу
    assert asyncio.run(svc.search("", MissionFilter(type="ROVER", limit=10))).source == "db"
    assert asyncio.run(svc.search("mars rover", MissionFilter())).source == "db"
    assert len(seen) == 3 and seen[2][0] == "mars rover"


def test_db_failure_too_returns_search_error():
    async def fallback(text, flt):
        raise OSError("db down")

    with pytest.raises(ConnectionError):
        asyncio.run(_service(fallback).search("", MissionFilter(type="ROVER")))


def _query_service(repo):
    from application.mission_services import MissionQueryService
    return MissionQueryService(repo, None)


def test_db_text_search_matches_every_word_with_filters():
    from adapters.outbound.in_memory_mission_repository import InMemoryMissionRepository
    repo = InMemoryMissionRepository()
    rows = [_mission(1).model_copy(update={"report": "The rover landed safely on Mars."}),
            _mission(2).model_copy(update={"report": "Dust storm hit the rover."}),
            _mission(3).model_copy(update={"report": "Orbiter mapped the surface.", "type": "ORBITER"})]
    asyncio.run(repo.save_many(rows))
    qs = _query_service(repo)
    page, note = asyncio.run(qs.search_db("ROVER mars", MissionFilter(limit=10)))
    assert [m.id for m in page.items] == ["m1"] and page.total_exact and "спрощений" in note
    page, _ = asyncio.run(qs.search_db("rover", MissionFilter(limit=1)))
    assert len(page.items) == 1 and page.total == 2 and not page.total_exact     # є наступна сторінка
    page, _ = asyncio.run(qs.search_db("surface", MissionFilter(type="ROVER", limit=10)))
    assert page.items == []


def test_db_text_search_timeout_is_reported_not_raised():
    from adapters.outbound.in_memory_mission_repository import InMemoryMissionRepository

    class SlowRepo(InMemoryMissionRepository):
        async def find_by_text(self, words, flt, timeout_s):
            raise RuntimeError("QueryCanceledError: canceling statement due to statement timeout")

    page, note = asyncio.run(_query_service(SlowRepo()).search_db("xyzzy", MissionFilter(limit=10)))
    assert page.items == [] and "збігів не знайдено" in note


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
        r = c.get("/api/search", params={"q": "Mars", "type": "ROVER"})
        assert r.status_code == 200 and r.json()["source"] == "db" and r.json()["note"]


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

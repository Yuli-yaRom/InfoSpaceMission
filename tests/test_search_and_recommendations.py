"""REST-рівень пошуку/рекомендацій (in-memory адаптери) + кеш-логіка RecommendationService."""
import asyncio

import pytest
from fastapi.testclient import TestClient

from adapters.outbound.in_memory_mission_repository import (
    InMemoryMissionRepository, InMemoryMissionSearch, InMemoryRecommendationCache,
)
from app import create_app
from application.mission_services import MissionCommandService, RecommendationService
from domain.mission_dtos import MissionCreateRequest


@pytest.fixture
def client():
    with TestClient(create_app(run_generator=False)) as c:
        yield c


def _id_of(client, name):
    items = client.get("/api/missions", params={"limit": 100}).json()["items"]
    return next(m["id"] for m in items if m["name"] == name)


def test_search_by_text(client):
    data = client.get("/api/search", params={"q": "марсохід"}).json()
    names = {h["mission"]["name"] for h in data["items"]}
    assert {"Curiosity", "Perseverance", "Opportunity", "Zhurong"} <= names


def test_search_with_filter(client):
    data = client.get("/api/search", params={"q": "Місяць", "type": "CREWED"}).json()
    assert {h["mission"]["name"] for h in data["items"]} == {"Apollo 11", "Apollo 17", "Artemis III"}


def test_created_mission_is_searchable_by_unique_marker(client):
    marker = "zqxmarker5121"          # слова немає в жодній іншій місії — знайдено має бути рівно одну
    created = client.post("/api/missions", json={
        "name": "Europa Clipper", "type": "PROBE", "agency_id": "NASA", "celestial_body_id": "europa",
        "launch_year": 2024, "description": f"Дослідження крижаного супутника {marker}"}).json()
    data = client.get("/api/search", params={"q": marker}).json()
    assert data["total"] == 1 and data["items"][0]["mission"]["id"] == created["id"]
    assert "<mark>" in str(data["items"][0]["highlights"])


def test_search_with_no_matches_is_empty_200_not_error(client):
    r = client.get("/api/search", params={"q": "zqxnothing9417"})
    assert r.status_code == 200
    assert r.json()["total"] == 0 and r.json()["items"] == []
    assert client.get("/api/search/recent").json()[0]["status"] == "Пусто"
    # фільтр, під який нічого не підпадає, — теж порожньо, а не помилка
    r = client.get("/api/search", params={"q": "Mars", "year_from": 2090, "year_to": 2091})
    assert r.status_code == 200 and r.json()["total"] == 0


def test_recommendations(client):
    recs = client.get(f"/api/missions/{_id_of(client, 'Curiosity')}/recommendations",
                      params={"limit": 3}).json()
    assert len(recs) == 3
    assert all("mars" in r["similarity_reason"] for r in recs)
    assert "Curiosity" not in {r["name"] for r in recs}


def test_recommendations_missing_mission(client):
    assert client.get("/api/missions/nope/recommendations").status_code == 404


class _CountingSearch(InMemoryMissionSearch):
    def __init__(self):
        super().__init__()
        self.similar_calls = 0

    async def find_similar(self, mission, limit):
        self.similar_calls += 1
        return await super().find_similar(mission, limit)


class _BrokenCache(InMemoryRecommendationCache):
    async def get(self, mission_id):
        raise ConnectionError("redis down")

    async def put(self, mission_id, items):
        raise ConnectionError("redis down")


def _setup(cache):
    repo, search = InMemoryMissionRepository(), _CountingSearch()
    cmd = MissionCommandService(repo, search)
    reqs = [MissionCreateRequest(name=f"M{i}", type="ROVER", agency_id="NASA",
                                 celestial_body_id="mars", launch_year=2000 + i) for i in range(4)]
    missions = asyncio.run(cmd.create_missions(reqs))
    return RecommendationService(repo, search, cache), search, missions[0].id


def test_second_call_served_from_cache():
    svc, search, mid = _setup(InMemoryRecommendationCache())
    first = asyncio.run(svc.recommend(mid, 2))
    second = asyncio.run(svc.recommend(mid, 2))
    assert first == second and search.similar_calls == 1


def test_works_when_cache_is_down():
    svc, search, mid = _setup(_BrokenCache())
    assert len(asyncio.run(svc.recommend(mid, 2))) == 2


def test_search_bulkhead_rejects_fast_instead_of_queueing():
    """Понад MAX_CONCURRENT одночасних пошуків — швидка відмова «перевантажено», а не черга без меж."""
    from application.mission_services import MissionSearchService
    from domain.mission_dtos import MissionFilter, SearchOverloadedError, SearchPageDTO

    class SlowSearch(InMemoryMissionSearch):
        async def search(self, text, flt):
            await asyncio.sleep(0.5)
            return SearchPageDTO(total=0, items=[])

    class NoCache:
        async def get(self, key):
            return None

        async def put(self, key, page, ttl):
            pass

    class NoRecent:
        async def push(self, entry, keep):
            pass

    async def scenario():
        svc = MissionSearchService(SlowSearch(), NoCache(), NoRecent(), max_concurrent=2)
        svc.QUEUE_WAIT_S = 0.1
        results = await asyncio.gather(*(svc.search(f"q{i}", MissionFilter()) for i in range(5)),
                                       return_exceptions=True)
        return svc, results

    svc, results = asyncio.run(scenario())
    assert sum(isinstance(r, SearchOverloadedError) for r in results) == 3 and svc.rejected == 3
    assert sum(not isinstance(r, Exception) for r in results) == 2


def test_overloaded_search_returns_503_with_retry_after(client, monkeypatch):
    from application.mission_services import MissionSearchService
    from domain.mission_dtos import SearchOverloadedError

    async def overloaded(self, text, flt):
        raise SearchOverloadedError("одночасно виконується 16 пошуків")
    monkeypatch.setattr(MissionSearchService, "_search_limited", overloaded)
    r = client.get("/api/search", params={"q": "zqxbulkhead1"})
    assert r.status_code == 503 and r.headers["retry-after"] == "1" and "перевантажений" in r.json()["detail"]

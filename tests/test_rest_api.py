import pytest
from fastapi.testclient import TestClient

from app import create_app


@pytest.fixture
def client():
    with TestClient(create_app(run_generator=False)) as c:
        yield c


def test_list_all_has_total_and_items(client):
    data = client.get("/api/missions").json()
    assert data["total"] == 17   # реальні місії з seed_data
    assert len(data["items"]) == 10  # limit за замовчуванням


def test_filter_body_and_type(client):
    data = client.get("/api/missions", params={"body": "mars", "type": "ROVER"}).json()
    assert data["total"] == 4
    assert all(m["celestial_body_id"] == "mars" and m["type"] == "ROVER" for m in data["items"])


def test_year_range_and_pagination(client):
    data = client.get("/api/missions", params={"year_from": 2000, "limit": 2, "offset": 2}).json()
    assert data["total"] == 8 and len(data["items"]) == 2


def test_create_then_read(client):
    payload = {"name": "Test-1", "type": "ROVER", "agency_id": "ESA",
               "celestial_body_id": "mars", "launch_year": 2030}
    res = client.post("/api/missions", json=payload)
    assert res.status_code == 201
    created = res.json()
    assert created["status"] == "PLANNED" and created["id"]
    assert client.get(f"/api/missions/{created['id']}").json()["name"] == "Test-1"
    assert client.get("/api/stats").json()["total_documents"] == 18


def test_create_validation_error(client):
    bad = {"name": "X", "type": "ROVER", "agency_id": "A", "celestial_body_id": "mars", "launch_year": 1800}
    assert client.post("/api/missions", json=bad).status_code == 422


def test_get_missing_returns_404(client):
    assert client.get("/api/missions/nope").status_code == 404


def test_generator_settings(client):
    res = client.put("/api/generator", json={"docs_per_second": 500, "batch_size": 2000})
    assert res.status_code == 200
    st = client.get("/api/generator").json()
    assert st["settings"]["docs_per_second"] == 500 and st["settings"]["batch_size"] == 2000
    assert client.put("/api/generator", json={"docs_per_second": 0}).status_code == 200  # пауза
    assert client.get("/api/generator").json()["state"] == "paused"
    assert client.put("/api/generator", json={"docs_per_second": -1}).status_code == 422


def test_list_total_is_exact_per_filter_from_search_index(client):
    """Різні фільтри — різна кількість (і сторінок): кількість точна, з пошукового індексу."""
    wide = client.get("/api/missions", params={"year_from": 1960, "year_to": 2030, "limit": 2}).json()
    narrow = client.get("/api/missions", params={"year_from": 1969, "year_to": 1972, "limit": 2}).json()
    assert wide["total_source"] == narrow["total_source"] == "elasticsearch"
    assert wide["total_exact"] and narrow["total_exact"]
    assert wide["total"] > narrow["total"] > 0


def test_list_total_falls_back_to_capped_sql_when_index_is_down():
    import asyncio

    from adapters.outbound.in_memory_mission_repository import InMemoryMissionRepository, InMemoryMissionSearch
    from application.mission_services import MissionQueryService
    from domain.mission_dtos import MissionDTO, MissionFilter

    class DownSearch(InMemoryMissionSearch):
        async def count_filtered(self, flt):
            raise ConnectionError("elasticsearch down")

    repo = InMemoryMissionRepository()
    asyncio.run(repo.save_many([MissionDTO(id=f"m{i}", name=f"M{i}", type="PROBE", status="ACTIVE", agency_id="NASA",
                                           celestial_body_id="mars", launch_year=2000) for i in range(12)]))
    svc = MissionQueryService(repo, DownSearch())
    svc.TOTAL_CAP = 5
    page = asyncio.run(svc.list_missions(MissionFilter(limit=3)))
    assert page.total_source == "sql" and page.total == 5 and page.total_exact is False
    page = asyncio.run(svc.list_missions(MissionFilter(limit=3, offset=6)))
    assert page.total == 10 and page.total_exact is False          # сторінка глибше межі — «далі» є
    page = asyncio.run(MissionQueryService(repo, DownSearch()).list_missions(MissionFilter(limit=3)))
    assert page.total == 12 and page.total_exact is True


def test_case_is_canonical_on_create_and_filters_any_case(client):
    m = client.post("/api/missions", json={"name": "Case", "type": "probe", "status": "planned",
                                           "agency_id": "NASA", "celestial_body_id": "Europa",
                                           "launch_year": 2033}).json()
    assert (m["type"], m["status"], m["celestial_body_id"]) == ("PROBE", "PLANNED", "europa")
    items = client.get("/api/missions", params={"type": "probe", "body": "EUROPA", "year_from": 2033}).json()["items"]
    assert [i["name"] for i in items] == ["Case"]


def test_list_sort_direction(client):
    desc = client.get("/api/missions", params={"limit": 100}).json()["items"]
    asc = client.get("/api/missions", params={"limit": 100, "order": "asc"}).json()["items"]
    years = [m["launch_year"] for m in desc]
    assert years == sorted(years, reverse=True)
    assert [m["launch_year"] for m in asc] == sorted(years)
    assert client.get("/api/missions", params={"order": "sideways"}).status_code == 422


def test_list_comes_from_search_index_when_a_shard_is_down():
    """Вимоги викладача: без шарди система працює з наявними даними — список береться з Elasticsearch."""
    import asyncio

    from adapters.outbound.in_memory_mission_repository import InMemoryMissionRepository, InMemoryMissionSearch
    from application.mission_services import MissionQueryService
    from domain.mission_dtos import MissionDTO, MissionFilter

    class ShardDown(InMemoryMissionRepository):
        async def find_by_filters(self, flt):
            raise ConnectionError("could not connect to citus-worker-2")

    missions = [MissionDTO(id=f"m{i}", name=f"M{i}", type="PROBE", status="ACTIVE", agency_id="NASA",
                           celestial_body_id="mars" if i % 2 else "moon", launch_year=2000 + i) for i in range(8)]
    search = InMemoryMissionSearch()
    asyncio.run(search.index_many(missions))
    page = asyncio.run(MissionQueryService(ShardDown(), search).list_missions(MissionFilter(body="mars", limit=3)))
    assert page.total_source == "elasticsearch-fallback" and page.total == 4
    assert all(m.celestial_body_id == "mars" for m in page.items) and len(page.items) == 3

    class AllDown(InMemoryMissionSearch):
        async def search(self, text, flt):
            raise ConnectionError("elasticsearch down")
    with pytest.raises(ConnectionError, match="citus"):                   # обидва недоступні — помилка БД
        asyncio.run(MissionQueryService(ShardDown(), AllDown()).list_missions(MissionFilter()))

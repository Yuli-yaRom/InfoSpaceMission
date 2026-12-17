"""Астронавти й екіпажі: (Астронавт)-[:БРАВ_УЧАСТЬ_У]->(Місія), профілі, пошук по біографіях, посилання."""
import asyncio
import uuid

import pytest
from fastapi.testclient import TestClient

from adapters.outbound.fake_generator import FakeGeneratorAdapter
from adapters.outbound.in_memory_mission_repository import InMemoryMissionRepository, InMemoryMissionSearch
from adapters.outbound.reference_data import ASTRONAUTS
from adapters.outbound.seed_data import seed_id, seed_missions
from application.links import mission_links
from application.mission_services import MissionCommandService
from application.seed_service import ensure_seed_missions
from domain.mission_dtos import CrewAssignmentDTO, MissionDTO


@pytest.fixture
def client():
    from app import create_app
    with TestClient(create_app(run_generator=False)) as c:
        yield c


def test_mission_details_show_crew_and_links(client):
    d = client.get(f"/api/missions/{seed_id('Apollo 11')}/details").json()
    crew = [(c["astronaut"]["name_en"], c["role"]) for c in d["crew_members"]]
    assert crew == [("Neil Armstrong", "командир"), ("Michael Collins", "пілот командного модуля"),
                    ("Buzz Aldrin", "пілот місячного модуля")]
    assert {link["kind"] for link in d["links"]} == {"broadcast", "model3d"}
    assert "Apollo+11" in d["links"][0]["url"]
    # Автоматичний апарат — без екіпажу
    assert client.get(f"/api/missions/{seed_id('Curiosity')}/details").json()["crew_members"] == []


def test_astronaut_profile_lists_missions_from_earliest(client):
    p = client.get("/api/astronauts/jim-lovell").json()
    assert p["name"] == "Джим Ловелл" and p["missions"]["total"] == 2
    assert [(m["mission"]["name"], m["role"]) for m in p["missions"]["items"]] == [
        ("Apollo 8", "пілот командного модуля"), ("Apollo 13", "командир")]
    assert any(link["kind"] == "profile" for link in p["links"])
    page2 = client.get("/api/astronauts/jim-lovell", params={"limit": 1, "offset": 1}).json()
    assert [m["mission"]["name"] for m in page2["missions"]["items"]] == ["Apollo 13"]
    assert client.get("/api/astronauts/nobody").status_code == 404


def test_astronaut_search_by_biography(client):
    everyone = client.get("/api/astronauts").json()
    assert everyone["total"] == len(ASTRONAUTS)
    found = client.get("/api/astronauts", params={"q": "first woman"}).json()
    assert [h["astronaut"]["id"] for h in found["items"]] == ["valentina-tereshkova"]
    assert "<mark>" in found["items"][0]["highlights"]["bio"][0]


def test_crew_survives_create_and_search(client):
    payload = {"name": "Test crew", "type": "CREWED", "agency_id": "NASA", "celestial_body_id": "moon",
               "launch_year": 2031, "crew": [{"astronaut_id": "buzz-aldrin", "role": "командир"}]}
    created = client.post("/api/missions", json=payload).json()
    assert created["crew"] == [{"astronaut_id": "buzz-aldrin", "role": "командир"}]
    profile = client.get("/api/astronauts/buzz-aldrin").json()
    assert profile["missions"]["total"] == 2


def test_generator_assigns_crew_only_to_crewed_missions():
    rows = FakeGeneratorAdapter._random_rows(2000)
    crewed = [m for m in rows if m.type == "CREWED"]
    assert crewed and all(1 <= len(m.crew) <= 4 for m in crewed)
    assert all(not m.crew for m in rows if m.type != "CREWED")
    known = {a.id for a in ASTRONAUTS}
    for m in crewed:
        ids = [c.astronaut_id for c in m.crew]
        assert len(set(ids)) == len(ids) and set(ids) <= known and m.crew[0].role == "командир"


def test_seeding_adds_only_missing_missions():
    repo = InMemoryMissionRepository()
    commands = MissionCommandService(repo, InMemoryMissionSearch())
    seeds = seed_missions()
    assert asyncio.run(ensure_seed_missions(repo, commands, seeds)) == len(seeds)
    assert asyncio.run(ensure_seed_missions(repo, commands, seeds)) == 0
    assert asyncio.run(repo.count()) == len(seeds)


def test_generated_missions_get_generic_links():
    m = MissionDTO(id="x", name="Gen-123", type="ROVER", status="ACTIVE", agency_id="NASA",
                   celestial_body_id="mars", launch_year=2000)
    assert all("Gen-123" not in link.url and "Mars+rover" in link.url for link in mission_links(m))


# ---------- SQL (SQLite — ті самі моделі й запити, що в PostgreSQL) ----------
def test_sql_crew_roundtrip(tmp_path):
    pytest.importorskip("aiosqlite")
    pytest.importorskip("asyncpg")
    from adapters.outbound.sql_mission_repository import SqlAstronautRepository, SqlMissionRepository

    def mission(year, crew):
        return MissionDTO(id=str(uuid.uuid4()), name=f"M{year}", type="CREWED", status="ACTIVE",
                          agency_id="NASA", celestial_body_id="moon", launch_year=year,
                          crew=[CrewAssignmentDTO(astronaut_id=a, role=r) for a, r in crew])

    async def scenario():
        repo = SqlMissionRepository(f"sqlite+aiosqlite:///{tmp_path}/crew.db")
        await repo.init_schema()
        astronauts = SqlAstronautRepository(repo.engine)
        a = mission(1990, [("gene-cernan", "командир"), ("ronald-evans", "пілот")])
        b = mission(1980, [("gene-cernan", "пілот")])
        assert await repo.insert_bulk([a, b]) == 2
        assert await repo.insert_bulk([a, b], idempotent=True) == 0      # повтор не дублює екіпаж
        await repo.save_many([mission(2000, [("gene-cernan", "командир")])])

        assert (await repo.find_by_id(a.id)).crew == a.crew
        details = await repo.find_details(a.id)
        assert [(c.astronaut.name_en, c.role) for c in details.crew_members] == [
            ("Gene Cernan", "командир"), ("Ronald Evans", "пілот")]
        page = await astronauts.missions_of("gene-cernan", limit=2, offset=0)
        assert page.total == 3 and [i.mission.launch_year for i in page.items] == [1980, 1990]
        assert len(await astronauts.list_all()) == len(ASTRONAUTS)
        assert (await astronauts.get("gene-cernan")).birth_year == 1934

        await repo.delete_ids([a.id])
        assert (await astronauts.missions_of("ronald-evans", 10, 0)).total == 0
        await repo.delete_all()
        assert (await astronauts.missions_of("gene-cernan", 10, 0)).total == 0
        await repo.close()
    asyncio.run(scenario())

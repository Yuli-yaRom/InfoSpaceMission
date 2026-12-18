"""Одна шарда недоступна: картка місії й схожі місії — з Elasticsearch, список не чекає «завислого»
вузла, а ручне додавання йде в чергу запису й дописується, коли вузол повернеться."""
import asyncio
import uuid

import pytest

from adapters.outbound.fake_generator import FakeGeneratorAdapter
from adapters.outbound.in_memory_mission_repository import InMemoryMissionRepository, InMemoryMissionSearch
from adapters.outbound.reference_data import details_from_reference
from application.mission_services import MissionCommandService, MissionQueryService, RecommendationService
from domain.mission_dtos import (
    CrewAssignmentDTO, GeneratorSettingsDTO, GeneratorSettingsPatch, MissionCreateRequest, MissionDTO, MissionFilter,
)
from tests.test_per_node_writes import NODE, NodeFlakyRepo


def _m(name="Probe", body="mars"):
    return MissionDTO(id=str(uuid.uuid4()), name=name, type="ROVER", status="ACTIVE", agency_id="NASA",
                      celestial_body_id=body, launch_year=2000, report="The rover landed near the crater.",
                      crew=[CrewAssignmentDTO(astronaut_id="neil-armstrong", role="командир")])


class DownRepo(InMemoryMissionRepository):
    """Шард недоступний: будь-яке читання — помилка з'єднання (як у Citus при вимкненому воркері)."""

    async def find_by_id(self, mission_id):
        raise ConnectionError("connection to the remote node citus-worker-2 failed")

    async def find_details(self, mission_id):
        raise ConnectionError("connection to the remote node citus-worker-2 failed")

    async def find_by_filters(self, flt):
        raise ConnectionError("connection to the remote node citus-worker-2 failed")


class HungRepo(InMemoryMissionRepository):
    """Вузол «завис»: запит не падає, а чекає."""

    async def find_by_filters(self, flt):
        await asyncio.sleep(60)


class NodeDownRepo(NodeFlakyRepo):
    """Ручний запис (save_many) на вимкнений вузол теж падає — як і пачка генератора."""

    async def save_many(self, missions):
        nodes = set(await self.cluster.nodes_for([m.id for m in missions]))
        if nodes & self.down:
            raise ConnectionError(f"connection to the remote node {sorted(nodes & self.down)[0]} failed")
        return await super().save_many(missions)


class _NoCache:
    async def get(self, key):
        return None

    async def put(self, key, items):
        pass


async def _indexed(*missions):
    search = InMemoryMissionSearch()
    await search.index_many(list(missions))
    return search


def test_details_come_from_index_with_references_when_shard_is_down():
    async def scenario():
        m = _m()
        q = MissionQueryService(DownRepo(), await _indexed(m), details_from_index=details_from_reference)
        return m, await q.get_details(m.id), await q.get_mission(m.id)

    m, details, mission = asyncio.run(scenario())
    assert details.source == "index" and details.name == m.name
    assert details.agency.id == "NASA" and details.celestial_body.id == "mars"
    assert [c.astronaut.id for c in details.crew_members] == ["neil-armstrong"]
    assert details.links                      # посилання будуються так само, як для картки з БД
    assert mission.id == m.id


def test_details_not_in_index_is_db_error_not_404():
    async def scenario():
        q = MissionQueryService(DownRepo(), await _indexed())
        await q.get_details("missing")

    with pytest.raises(ConnectionError):      # 503 «БД недоступна», а не неправдиве «не знайдено»
        asyncio.run(scenario())


def test_recommendations_work_when_shard_with_mission_is_down():
    async def scenario():
        m, other = _m("Rover A"), _m("Rover B")
        recs = RecommendationService(DownRepo(), await _indexed(m, other), _NoCache())
        return other, await recs.recommend(m.id, limit=3)

    other, items = asyncio.run(scenario())
    assert other.id in [r.mission_id for r in items]


def test_hung_node_list_falls_back_to_index_without_waiting():
    async def scenario():
        m = _m()
        q = MissionQueryService(HungRepo(), await _indexed(m))
        q.LIST_TIMEOUT_S = 0.2
        return await asyncio.wait_for(q.list_missions(MissionFilter(limit=10)), 5)

    page = asyncio.run(scenario())
    assert page.total_source == "elasticsearch-fallback" and page.total == 1


def test_manual_add_is_queued_while_node_is_down_and_written_after_return():
    def req(name):
        return MissionCreateRequest(name=name, type="ROVER", agency_id="NASA", celestial_body_id="mars",
                                    launch_year=2030)

    async def scenario():
        repo, search = NodeDownRepo(), InMemoryMissionSearch()
        cmd = MissionCommandService(repo, search)
        gen = FakeGeneratorAdapter(cmd, GeneratorSettingsDTO(docs_per_second=0, index_search=False),
                                   buffer_limit=50_000, retry_max_s=0.05, router=repo.cluster)
        gen.TICK = 0.02
        cmd.queue = gen.accept
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.05)
        repo.down = {NODE}
        # Шукаємо місію, яка потрапить саме на вимкнений вузол (id випадковий — пробуємо кілька)
        for i in range(50):
            m, queued = await cmd.submit_mission(req(f"Manual {i}"))
            if queued:
                break
        assert queued, "жодна місія не потрапила на вимкнений вузол"
        assert await repo.find_by_id(m.id) is None           # у БД ще немає
        assert (await search.get_by_id(m.id)).name == m.name  # а пошук її вже знаходить
        assert gen.status().parked.get(NODE, 0) >= 1 or gen.pending >= 1
        repo.down = set()
        for _ in range(250):
            if await repo.find_by_id(m.id) is not None:
                break
            await asyncio.sleep(0.02)
        written = await repo.find_by_id(m.id)
        gen.update(GeneratorSettingsPatch(docs_per_second=0))
        task.cancel()
        return written, gen

    written, gen = asyncio.run(scenario())
    assert written is not None and written.name.startswith("Manual")
    assert gen.generated == gen.inserted + gen.pending + gen.discarded


def test_manual_add_without_running_queue_returns_db_error():
    async def scenario():
        repo = NodeDownRepo()
        repo.down = {NODE}
        cmd = MissionCommandService(repo, InMemoryMissionSearch())
        cmd.queue = FakeGeneratorAdapter(cmd).accept        # генератор не запущено
        for i in range(50):
            await cmd.submit_mission(MissionCreateRequest(name=f"M{i}", type="ROVER", agency_id="NASA",
                                                          celestial_body_id="mars", launch_year=2030))

    with pytest.raises(RuntimeError):
        asyncio.run(scenario())

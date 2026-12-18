"""Переповнення черги вузла: сповіщення адміністратору й три дії — очистити, вивантажити на диск,
перерозподілити на інші вузли. Інваріант: згенеровано = записано + чекає + відкинуто адміністратором."""
import asyncio

import pytest

from adapters.outbound.fake_generator import FakeGeneratorAdapter
from adapters.outbound.in_memory_mission_repository import InMemoryMissionSearch
from adapters.outbound.in_memory_shards import NODES
from adapters.outbound.overflow_staging import InMemoryOverflowStaging
from adapters.outbound.state_files import FileBufferJournal, FileOverflowSpill
from application.mission_services import MissionCommandService
from application.write_ledger import WriteLedger
from domain.mission_dtos import GeneratorSettingsDTO, GeneratorSettingsPatch
from tests.test_per_node_writes import NODE, NodeFlakyRepo

LIMIT = 3000


def _gen(repo, tmp_path, spill=True, staging=None, **settings):
    search = InMemoryMissionSearch()
    ledger = WriteLedger()
    cmd = MissionCommandService(repo, search, ledger)
    s = dict(docs_per_second=8000, batch_size=300, writers=3, index_search=True)
    s.update(settings)
    gen = FakeGeneratorAdapter(cmd, GeneratorSettingsDTO(**s), buffer_limit=LIMIT, retry_max_s=0.05,
                               journal=FileBufferJournal(str(tmp_path / "buffer")), router=repo.cluster,
                               spill=FileOverflowSpill(str(tmp_path / "overflow")) if spill else None,
                               staging=staging)
    gen.TICK = 0.02
    events = []
    gen.on_event = lambda level, msg: events.append((level, msg))
    return gen, search, ledger, events


async def _until(cond, timeout=5.0):
    for _ in range(int(timeout / 0.02)):
        if cond():
            return True
        await asyncio.sleep(0.02)
    return False


async def _fill(gen, repo):
    """Вузол вимкнено, поки черга не заповниться (джерело пригальмовано)."""
    repo.down = {NODE}
    assert await _until(lambda: gen.status().overflow is not None and gen.status().overflow.level == "full")


async def _finish(gen, repo, task):
    gen.update(GeneratorSettingsPatch(docs_per_second=0))
    repo.down = set()
    assert await _until(lambda: gen.pending == 0, timeout=10)
    task.cancel()


def _invariant(gen):
    assert gen.generated == gen.inserted + gen.pending + gen.discarded


def test_alert_warning_then_full_with_node_and_actions(tmp_path):
    async def scenario():
        repo = NodeFlakyRepo()
        gen, _, _, events = _gen(repo, tmp_path, staging=InMemoryOverflowStaging(NODES))
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.2)
        await _fill(gen, repo)
        ov = gen.status().overflow
        assert ov.node == NODE and ov.node_rows > 0 and ov.limit == LIMIT and ov.since
        assert ov.actions == ["clear", "disk", "redistribute"]
        assert gen.memory_pending <= LIMIT                      # backpressure тримає межу
        warns = [m for lvl, m in events if "Черга заповнена" in m]
        fulls = [m for lvl, m in events if "Черга повна" in m]
        # «Заповнена на 80 %» може й не з'явитися, якщо між перевірками черга перескочила одразу в «повна»
        assert len(warns) <= 1 and len(fulls) == 1 and NODE in fulls[0] and "запис, у його черзі" in fulls[0]
        await _finish(gen, repo, task)
        assert gen.status().overflow is None and any("Черга звільнилась" in m for _, m in events)
        _invariant(gen)
        assert await repo.count() == gen.generated
    asyncio.run(scenario())


def test_clear_needs_confirmation_drops_rows_and_cleans_journal(tmp_path):
    async def scenario():
        repo = NodeFlakyRepo()
        gen, _, ledger, events = _gen(repo, tmp_path)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.2)
        await _fill(gen, repo)
        with pytest.raises(PermissionError):
            await gen.overflow_action("clear", NODE)
        gen.update(GeneratorSettingsPatch(docs_per_second=0))   # нові рядки вузла не додаються
        await asyncio.sleep(0.2)
        res = await gen.overflow_action("clear", NODE, confirm=True)
        assert res.rows > 0 and gen.discarded == res.rows
        assert NODE not in gen.status().parked and gen.status().state != "partial"
        assert any("відкинуто" in m for _, m in events)
        await _finish(gen, repo, task)
        _invariant(gen)
        assert await repo.count() == gen.generated - gen.discarded == ledger.total()
        assert not list((tmp_path / "buffer").glob("*.jsonl"))   # копії пачок на диску прибрано
    asyncio.run(scenario())


def test_spill_to_disk_frees_memory_others_keep_writing_then_drains(tmp_path):
    async def scenario():
        repo = NodeFlakyRepo()
        gen, _, ledger, _ = _gen(repo, tmp_path)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.2)
        await _fill(gen, repo)
        res = await gen.overflow_action("disk", NODE)
        st = gen.status()
        assert res.rows > 0 and st.spilled[NODE] >= res.rows and st.parked[NODE] < res.rows
        assert list((tmp_path / "overflow").rglob("*.jsonl"))
        before = gen.inserted
        await asyncio.sleep(0.3)
        assert gen.inserted > before                             # інші вузли знову пишуть
        _invariant(gen)
        await _finish(gen, repo, task)
        _invariant(gen)
        assert await repo.count() == gen.generated == ledger.total()
        assert len({m.id for m in repo.all()}) == gen.generated
        assert not list((tmp_path / "overflow").rglob("*.jsonl"))
    asyncio.run(scenario())


def test_redistribute_to_other_nodes_searchable_then_moved_to_own_shard(tmp_path):
    async def scenario():
        repo = NodeFlakyRepo()
        staging = InMemoryOverflowStaging(NODES)
        gen, search, ledger, _ = _gen(repo, tmp_path, staging=staging)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.2)
        await _fill(gen, repo)
        gen.update(GeneratorSettingsPatch(docs_per_second=0))
        await asyncio.sleep(0.2)
        res = await gen.overflow_action("redistribute", NODE)
        counts = await staging.counts()
        assert counts[NODE] == res.rows == gen.status().staged[NODE]
        assert all(not rows or holder != NODE for holder, rows in staging._rows.items())
        assert await search.count() >= gen.inserted + res.rows   # пошук уже знаходить
        _invariant(gen)
        await _finish(gen, repo, task)
        assert await staging.counts() == {}
        assert await repo.count() == gen.generated == ledger.total()
    asyncio.run(scenario())


def test_spilled_rows_survive_restart(tmp_path):
    async def scenario():
        repo = NodeFlakyRepo()
        gen, _, _, _ = _gen(repo, tmp_path)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.2)
        await _fill(gen, repo)
        gen.update(GeneratorSettingsPatch(docs_per_second=0))
        await asyncio.sleep(0.2)
        await gen.overflow_action("disk", NODE)
        task.cancel()                                           # «падіння» застосунку
        await asyncio.sleep(0.05)
        spilled_ids = {m.id for f in (tmp_path / "overflow").rglob("*.jsonl")
                       for m in FileOverflowSpill(str(tmp_path / "overflow")).load(NODE, f.stem)}
        repo.down = set()
        gen2, _, _, events = _gen(repo, tmp_path, docs_per_second=0)
        task2 = asyncio.create_task(gen2.run())
        assert await _until(lambda: gen2.generated > 0 and gen2.pending == 0, timeout=10)
        task2.cancel()
        assert spilled_ids and spilled_ids <= {m.id for m in repo.all()}
        assert any("вивантажених на диск" in m for _, m in events)
    asyncio.run(scenario())


def test_auto_policy_spills_without_admin(tmp_path):
    async def scenario():
        repo = NodeFlakyRepo()
        gen, _, _, events = _gen(repo, tmp_path, overflow_policy="disk")
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.2)
        repo.down = {NODE}
        assert await _until(lambda: gen.status().spilled.get(NODE, 0) > 0)
        assert any("Автоматично" in m for _, m in events)
        await _finish(gen, repo, task)
        assert await repo.count() == gen.generated
    asyncio.run(scenario())


def test_rest_overflow_errors():
    from fastapi.testclient import TestClient
    from app import create_app
    with TestClient(create_app(run_generator=False)) as c:
        r = c.post("/api/generator/overflow", json={"action": "disk", "node": "nope"})
        assert r.status_code == 404
        r = c.post("/api/generator/overflow", json={"action": "boom", "node": "x"})
        assert r.status_code == 422
        assert c.get("/api/generator").json()["overflow"] is None


def test_alert_once_per_episode_with_hysteresis(tmp_path):
    repo = NodeFlakyRepo()
    gen, _, _, events = _gen(repo, tmp_path)
    for used in (1000, 2500, 2300, 1900, 2950, 2500, 2950, 2000, 1700, 2500):
        gen._queued_rows = used
        gen._check_overflow()
    levels = [m.split(" ")[1] for _, m in events]
    # 2500 → warning; 1900 ще не знімає (поріг 60 %); 2950 → full один раз; 1700 → знято; 2500 → новий епізод
    assert levels == ["заповнена", "повна", "звільнилась", "заповнена"]

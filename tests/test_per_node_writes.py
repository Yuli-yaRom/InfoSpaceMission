"""Запис по вузлах: відмова одного вузла не зупиняє запис на інші, його рядки чекають у черзі й
дописуються після повернення; координатор недоступний — повторюються пачки цілком. Нічого не губиться."""
import asyncio

from adapters.outbound.fake_generator import FakeGeneratorAdapter
from adapters.outbound.in_memory_mission_repository import InMemoryMissionRepository, InMemoryMissionSearch
from adapters.outbound.in_memory_shards import InMemoryShardCluster
from adapters.outbound.state_files import FileBufferJournal
from application.mission_services import MissionCommandService
from application.write_ledger import WriteLedger
from domain.mission_dtos import GeneratorSettingsDTO, GeneratorSettingsPatch

NODE = "fake-worker-2"


class NodeFlakyRepo(InMemoryMissionRepository):
    """Пачка, що зачіпає «вимкнений» вузол, не записується зовсім (як транзакція COPY у Citus)."""

    def __init__(self):
        super().__init__()
        self.cluster = InMemoryShardCluster(self)
        self.down: set = set()

    async def insert_bulk(self, missions, idempotent=False):
        nodes = set(await self.cluster.nodes_for([m.id for m in missions]))
        if nodes & self.down:
            raise ConnectionError(f"connection to the remote node {sorted(nodes & self.down)[0]} failed")
        return await super().insert_bulk(missions, idempotent)

    async def rows_on(self, node):
        ids = [m.id for m in self.all()]
        return sum(n == node for n in await self.cluster.nodes_for(ids))


class FlakyRouter:
    def __init__(self, cluster):
        self.cluster = cluster
        self.down = False

    async def nodes_for(self, ids):
        if self.down:
            raise ConnectionError("coordinator is down")
        return await self.cluster.nodes_for(ids)


def _generator(repo, router, journal=None, **settings):
    ledger = WriteLedger()
    cmd = MissionCommandService(repo, InMemoryMissionSearch(), ledger)
    gen = FakeGeneratorAdapter(cmd, GeneratorSettingsDTO(index_search=False, **settings), buffer_limit=50_000,
                               retry_max_s=0.05, journal=journal, router=router)
    gen.TICK = 0.02
    return gen, ledger


async def _drain(gen, task, timeout=5.0):
    gen.update(GeneratorSettingsPatch(docs_per_second=0))
    for _ in range(int(timeout / 0.05)):
        await asyncio.sleep(0.05)
        if gen.pending == 0:
            break
    task.cancel()


def test_one_node_down_others_keep_writing_and_its_queue_drains(tmp_path):
    async def scenario():
        repo = NodeFlakyRepo()
        journal = FileBufferJournal(str(tmp_path / "buffer"))
        gen, ledger = _generator(repo, repo.cluster, journal, docs_per_second=5000, batch_size=300, writers=3)
        events = []
        gen.on_event = lambda level, msg: events.append((level, msg))
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.3)

        repo.down = {NODE}
        await asyncio.sleep(0.2)
        before, on_node = gen.inserted, await repo.rows_on(NODE)
        await asyncio.sleep(0.5)
        st = gen.status()
        assert st.state == "partial"
        assert set(st.parked) == {NODE} and st.parked[NODE] > 0
        assert gen.inserted > before                       # інші вузли пишуть далі
        assert await repo.rows_on(NODE) == on_node         # на вимкнений — нічого
        assert journal.load()                              # незаписані частини збережені на диску
        assert any(level == "warn" and NODE in msg for level, msg in events)

        repo.down = set()
        await _drain(gen, task)
        st = gen.status()
        assert st.pending == 0 and st.parked == {} and st.state == "paused"
        assert st.generated == st.inserted == await repo.count() == ledger.total()
        assert journal.load() == []                        # копії пачок видалено лише після запису всіх частин
        assert any(level == "ok" and NODE in msg for level, msg in events)

    asyncio.run(scenario())


def test_all_nodes_down_is_retrying_and_bounded():
    async def scenario():
        repo = NodeFlakyRepo()
        repo.down = {"fake-worker-1", "fake-worker-2", "fake-worker-3"}
        gen, _ = _generator(repo, repo.cluster, docs_per_second=200_000, batch_size=500, writers=2)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.5)
        st = gen.status()
        assert st.state == "retrying" and st.inserted == 0
        assert gen.pending <= gen.buffer_limit and gen.generated == gen.pending
        task.cancel()

    asyncio.run(scenario())


def test_coordinator_down_retries_whole_batches_without_loss():
    async def scenario():
        repo = NodeFlakyRepo()
        router = FlakyRouter(repo.cluster)
        gen, ledger = _generator(repo, router, docs_per_second=3000, batch_size=200, writers=2)
        events = []
        gen.on_event = lambda level, msg: events.append(level)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.2)
        router.down = True
        await asyncio.sleep(0.3)
        st = gen.status()
        assert st.state == "retrying" and st.failed_attempts > 0 and st.parked == {}
        router.down = False
        await _drain(gen, task)
        st = gen.status()
        assert st.pending == 0 and st.generated == st.inserted == await repo.count() == ledger.total()
        assert events and events[0] == "warn" and "ok" in events

    asyncio.run(scenario())


def test_restart_while_node_down_restores_queue_without_duplicates(tmp_path):
    async def scenario():
        repo = NodeFlakyRepo()
        journal_dir = str(tmp_path / "buffer")
        gen, _ = _generator(repo, repo.cluster, FileBufferJournal(journal_dir),
                            docs_per_second=3000, batch_size=200, writers=2)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.2)
        repo.down = {NODE}
        await asyncio.sleep(0.3)
        task.cancel()                                     # «падіння» застосунку, черга вузла — лише на диску
        generated = gen.generated
        await asyncio.sleep(0.05)

        repo.down = set()
        gen2, _ = _generator(repo, repo.cluster, FileBufferJournal(journal_dir), docs_per_second=0,
                             batch_size=200, writers=2)
        task2 = asyncio.create_task(gen2.run())
        await _drain(gen2, task2)
        # Частини, записані до «падіння», повторно не додаються (ідемпотентно), решта дописана
        assert await repo.count() == generated
        assert len({m.id for m in repo.all()}) == generated

    asyncio.run(scenario())


def test_metrics_show_per_node_rates_dead_node_zero_and_its_queue_growing():
    """Демонстрація на захисті: швидкість живих вузлів не падає, черга вимкненого росте."""
    from application.load_metrics import MetricsRecorder

    async def scenario():
        repo = NodeFlakyRepo()
        gen, ledger = _generator(repo, repo.cluster, docs_per_second=3000, batch_size=300, writers=3)
        rec = MetricsRecorder(repo, gen, ledger, interval=0.2)
        task = asyncio.create_task(gen.run())
        rec_task = asyncio.create_task(rec.run())
        await asyncio.sleep(1.2)
        before = rec.samples()[-4:]
        repo.down = {NODE}
        await asyncio.sleep(1.4)
        after = rec.samples()[-3:]
        rec_task.cancel()
        await _drain(gen, task)
        return before, after

    def avg(samples, node):   # середнє за кілька точок: окрема точка під навантаженням CPU шумна
        return sum(s.node_rates.get(node, 0) for s in samples) / len(samples)

    before, after = asyncio.run(scenario())
    nodes = set(before[-1].node_rates)
    others = sorted(nodes - {NODE})
    assert NODE in nodes and len(others) == 2 and all(avg(before, n) > 0 for n in nodes)
    assert after[-1].node_rates[NODE] == 0 and after[-1].node_queued[NODE] > after[0].node_queued[NODE] > 0
    for node in others:
        assert avg(after, node) > 0.4 * avg(before, node)       # живі вузли пишуть, як і раніше

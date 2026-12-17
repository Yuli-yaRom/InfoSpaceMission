"""Фонове читання з БД: швидкість з повзунка, кількість поточних читань, повтори ≤ 20 %."""
import asyncio
import uuid

from fastapi.testclient import TestClient

from adapters.outbound.in_memory_mission_repository import InMemoryAstronautRepository, InMemoryMissionRepository
from application.shadow_reader import ShadowReader
from domain.mission_dtos import CrewAssignmentDTO, MissionDTO, ShadowReadSettingsDTO, ShadowReadSettingsPatch


def _repo(n=5000):
    repo = InMemoryMissionRepository()
    asyncio.run(repo.save_many([
        MissionDTO(id=str(uuid.uuid4()), name=f"M{i}", type="CREWED", status="ACTIVE", agency_id="NASA",
                   celestial_body_id="moon", launch_year=1960 + i % 70,
                   crew=[CrewAssignmentDTO(astronaut_id="jim-lovell", role="командир")]) for i in range(n)]))
    return repo


class SlowRepo(InMemoryMissionRepository):
    def __init__(self, delay=0.2, fail=False):
        super().__init__()
        self.delay, self.fail = delay, fail
        self.max_seen = 0
        self.now = 0

    async def _slow(self):
        self.now += 1
        self.max_seen = max(self.max_seen, self.now)
        try:
            await asyncio.sleep(self.delay)
            if self.fail:
                raise ConnectionError("worker down")
        finally:
            self.now -= 1

    async def find_by_id(self, mission_id):
        await self._slow()

    async def find_details(self, mission_id):
        await self._slow()


async def _run(reader, seconds):
    task = asyncio.create_task(reader.run())
    await asyncio.sleep(seconds)
    reader.update(ShadowReadSettingsPatch(reads_per_second=0))
    for _ in range(40):
        if reader.in_flight == 0:
            break
        await asyncio.sleep(0.05)
    task.cancel()


def test_rate_mix_and_repeats_within_20_percent():
    repo = _repo()
    reader = ShadowReader(repo, InMemoryAstronautRepository(repo),
                          ShadowReadSettingsDTO(reads_per_second=2000, repeat_ratio=0.2))
    asyncio.run(_run(reader, 1.5))
    st = reader.status()
    assert st.completed > 1000 and st.errors == 0 and st.in_flight == 0
    assert 5 <= st.repeat_pct <= 20                    # повтори є, але не більше 20 %
    assert {"mission", "details", "astronaut"} <= set(st.by_kind)
    assert st.latency_avg_ms is not None and st.reads_per_second > 0


def test_no_repeats_when_ratio_is_zero():
    repo = _repo()
    reader = ShadowReader(repo, InMemoryAstronautRepository(repo),
                          ShadowReadSettingsDTO(reads_per_second=1000, repeat_ratio=0.0))
    asyncio.run(_run(reader, 0.8))
    assert reader.status().completed > 300 and reader.status().repeats == 0


def test_in_flight_is_capped_and_extra_reads_are_skipped():
    repo = SlowRepo(delay=0.2)
    asyncio.run(repo.save_many(_repo(500).all()))
    reader = ShadowReader(repo, InMemoryAstronautRepository(repo),
                          ShadowReadSettingsDTO(reads_per_second=1000, max_in_flight=5))

    async def scenario():
        task = asyncio.create_task(reader.run())
        peak = 0
        for _ in range(20):
            await asyncio.sleep(0.05)
            peak = max(peak, reader.status().in_flight)
        task.cancel()
        return peak

    peak = asyncio.run(scenario())
    assert 0 < peak <= 5 and repo.max_seen <= 5 and reader.skipped > 0


def test_errors_are_counted_and_reading_continues():
    repo = SlowRepo(delay=0.0, fail=True)
    asyncio.run(repo.save_many(_repo(500).all()))
    reader = ShadowReader(repo, InMemoryAstronautRepository(repo), ShadowReadSettingsDTO(reads_per_second=500))
    asyncio.run(_run(reader, 0.5))
    st = reader.status()
    assert st.errors > 0 and "ConnectionError" in st.last_error
    assert st.by_kind.get("astronaut", 0) > 0          # інші види читань тривають


def test_rest_reader_endpoints():
    from app import create_app
    with TestClient(create_app(run_generator=False)) as c:
        st = c.get("/api/reader").json()
        assert st["settings"]["reads_per_second"] == 0 and st["in_flight"] == 0
        st = c.put("/api/reader", json={"reads_per_second": 300, "max_in_flight": 8}).json()
        assert st["settings"]["reads_per_second"] == 300 and st["settings"]["max_in_flight"] == 8
        assert c.put("/api/reader", json={"repeat_ratio": 0.5}).status_code == 422   # вимога: ≤ 20 %


def test_reader_runs_in_separate_process_and_restarts(tmp_path, monkeypatch):
    """Справжній дочірній процес (python -m adapters.outbound.reader_process) над SQLite: повзунок іде
    в процес через stdin, статус повертається через stdout; упалий процес перезапускається."""
    import os
    import signal

    import pytest
    pytest.importorskip("aiosqlite")
    from adapters.outbound.reader_process import ShadowReaderProcess
    from adapters.outbound.sql_mission_repository import SqlMissionRepository

    monkeypatch.chdir(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))   # python -m шукає пакет тут
    monkeypatch.setenv("LOG_CONFIG", "config/logging.yaml")
    url = f"sqlite+aiosqlite:///{tmp_path}/reader.db"
    rows = _repo(300).all()

    async def scenario():
        repo = SqlMissionRepository(url)
        await repo.init_schema()
        await repo.insert_bulk(rows)
        await repo.close()

        proc = ShadowReaderProcess(url, ShadowReadSettingsDTO(reads_per_second=100))
        proc.RESTART_DELAY = 0.2
        task = asyncio.create_task(proc.run())
        for _ in range(100):
            await asyncio.sleep(0.1)
            if proc.status().completed > 20:
                break
        st = proc.status()
        assert st.completed > 20 and st.errors == 0 and st.settings.reads_per_second == 100
        assert proc._proc.pid != os.getpid()

        proc.update(ShadowReadSettingsPatch(reads_per_second=0))
        await asyncio.sleep(1.5)
        done = proc.status().completed
        await asyncio.sleep(1.0)
        assert proc.status().completed == done            # повзунок на 0 — процес перестав читати

        proc._proc.send_signal(signal.SIGKILL)             # «падіння» процесу читання
        for _ in range(100):
            await asyncio.sleep(0.1)
            if proc.restarts and proc._proc.returncode is None and proc.status().completed == 0:
                break
        assert proc.restarts == 1 and proc._proc.returncode is None
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        assert proc._proc.returncode is not None           # після зупинки застосунку процес завершено

    asyncio.run(scenario())


def test_lagging_loop_counts_missed_reads_as_skipped():
    """Якщо цикл читача відстав (процес зайнятий), невиконані читання не губляться мовчки, а йдуть у «пропущено»."""
    import time as _time
    repo = _repo(500)
    reader = ShadowReader(repo, InMemoryAstronautRepository(repo), ShadowReadSettingsDTO(reads_per_second=1000))

    async def scenario():
        task = asyncio.create_task(reader.run())
        await asyncio.sleep(0.3)
        _time.sleep(2.5)                     # блокуємо цикл подій на 2,5 с
        await asyncio.sleep(0.3)
        task.cancel()

    asyncio.run(scenario())
    assert reader.skipped >= 1000

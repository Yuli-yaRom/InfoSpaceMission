"""Повтори запису з випадковою паузою (jitter): не синхронно після спільної відмови."""
from adapters.outbound.fake_generator import FakeGeneratorAdapter
from adapters.outbound.in_memory_mission_repository import InMemoryMissionRepository, InMemoryMissionSearch
from application.mission_services import MissionCommandService


def test_backoff_grows_is_capped_and_jittered():
    gen = FakeGeneratorAdapter(MissionCommandService(InMemoryMissionRepository(), InMemoryMissionSearch()),
                               retry_max_s=5.0)
    for attempts, base in [(1, 0.5), (2, 1.0), (3, 2.0), (4, 4.0), (5, 5.0), (12, 5.0)]:
        values = [gen._backoff(attempts) for _ in range(200)]
        assert all(base * 0.5 <= v <= base for v in values), (attempts, min(values), max(values))
        assert len({round(v, 6) for v in values}) > 50        # справді випадкові, а не одне значення

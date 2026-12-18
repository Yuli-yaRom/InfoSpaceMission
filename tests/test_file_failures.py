"""Збої запису файлів (тека недоступна, диск заповнений) не валять застосунок: генератор пише з пам'яті з
попередженням і прапорцем у статусі; доіндексація тримає чергу в пам'яті; логи йдуть у консоль."""
import asyncio
import errno
import logging

from adapters.outbound.in_memory_mission_repository import InMemoryMissionRepository, InMemoryMissionSearch
from adapters.outbound.state_files import FileBufferJournal, FileOverflowSpill, FileSearchBacklog
from application.search_sync import SearchSync
from domain.mission_dtos import GeneratorSettingsPatch
from tests.test_overflow_actions import _gen, _until
from tests.test_per_node_writes import NodeFlakyRepo


def _blocked(tmp_path):
    """Шлях, який неможливо створити навіть від root: «тека» всередині звичайного файлу."""
    f = tmp_path / "not-a-dir"
    f.write_text("x")
    return f / "spool"


def test_unwritable_spool_does_not_crash_on_startup(tmp_path):
    base = _blocked(tmp_path)
    journal = FileBufferJournal(str(base / "buffer"))      # без винятку
    assert journal.load() == []
    assert FileOverflowSpill(str(base / "overflow")).list() == []
    assert FileSearchBacklog(str(base / "backlog.txt")).load() == ([], False)


def test_generator_keeps_writing_when_disk_is_full_and_recovers(tmp_path, monkeypatch):
    async def scenario():
        repo = NodeFlakyRepo()
        gen, _, _, events = _gen(repo, tmp_path, docs_per_second=3000)
        assert gen.status().journal_ok is True
        real_append = FileBufferJournal.append

        def full(self, key, rows):
            raise OSError(errno.ENOSPC, "No space left on device")
        monkeypatch.setattr(FileBufferJournal, "append", full)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.4)
        st = gen.status()
        assert st.journal_ok is False and gen.inserted > 0          # запис у БД триває
        warns = [m for lvl, m in events if "не зберігається на диск" in m]
        assert len(warns) == 1                                     # одне попередження, не на кожну пачку
        monkeypatch.setattr(FileBufferJournal, "append", real_append)
        assert await _until(lambda: gen.status().journal_ok is True)
        assert any("знову пишеться" in m for _, m in events)
        gen.update(GeneratorSettingsPatch(docs_per_second=0))
        assert await _until(lambda: gen.pending == 0)
        task.cancel()
        assert await repo.count() == gen.generated
    asyncio.run(scenario())


def test_generator_with_blocked_spool_dir_runs_in_memory(tmp_path):
    async def scenario():
        repo = InMemoryMissionRepository()
        from application.mission_services import MissionCommandService
        from application.write_ledger import WriteLedger
        from adapters.outbound.fake_generator import FakeGeneratorAdapter
        from domain.mission_dtos import GeneratorSettingsDTO
        gen = FakeGeneratorAdapter(MissionCommandService(repo, InMemoryMissionSearch(), WriteLedger()),
                                   GeneratorSettingsDTO(docs_per_second=2000, index_search=False),
                                   journal=FileBufferJournal(str(_blocked(tmp_path) / "buffer")))
        gen.TICK = 0.02
        events = []
        gen.on_event = lambda level, msg: events.append((level, msg))
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.3)
        gen.update(GeneratorSettingsPatch(docs_per_second=0))
        assert await _until(lambda: gen.pending == 0)
        task.cancel()
        assert gen.status().journal_ok is False and await repo.count() == gen.generated > 0
        assert sum("не зберігається на диск" in m for _, m in events) == 1
    asyncio.run(scenario())


def test_search_backlog_write_failure_keeps_queue_in_memory(tmp_path):
    class Broken(FileSearchBacklog):
        def add(self, ids):
            raise OSError(errno.ENOSPC, "No space left on device")

        def replace(self, ids, full):
            raise OSError(errno.ENOSPC, "No space left on device")

    sync = SearchSync(InMemoryMissionRepository(), InMemoryMissionSearch(), Broken(str(tmp_path / "b.txt")))
    events = []
    sync.on_event = lambda level, msg: events.append((level, msg))
    sync.mark(["a", "b"])
    sync.mark(["c"])
    assert sync.status().pending == 3
    sync.mark_full()
    assert sync.status().full and [lvl for lvl, _ in events] == ["warn"]


def test_logging_falls_back_to_console_when_log_file_unwritable(tmp_path, monkeypatch, capsys):
    import yaml
    from logging_setup import configure_logging
    cfg = yaml.safe_load(open("config/logging.yaml", encoding="utf-8"))
    blocked = _blocked(tmp_path)
    cfg["handlers"]["file"]["filename"] = str(blocked / "app.log")
    cfg["handlers"]["problems"]["filename"] = str(tmp_path / "errors.log")
    path = tmp_path / "logging.yaml"
    path.write_text(yaml.safe_dump(cfg, allow_unicode=True), encoding="utf-8")
    try:
        configure_logging(str(path))                                 # без винятку
        root = logging.getLogger()
        kinds = {type(h).__name__ for h in root.handlers}
        assert "SafeRotatingFileHandler" in kinds                    # problems лишився
        assert not any(getattr(h, "baseFilename", "").startswith(str(blocked)) for h in root.handlers)
        assert "Файл логів недоступний" in capsys.readouterr().out
    finally:
        configure_logging()
        logging.getLogger().handlers.clear()


def test_log_file_write_error_does_not_raise_and_warns_once(tmp_path, capsys):
    from logging_setup import SafeRotatingFileHandler
    h = SafeRotatingFileHandler(str(tmp_path / "x.log"))
    lg = logging.getLogger("test.safe")
    lg.addHandler(h)
    lg.propagate = False

    class Broken:
        def write(self, s):
            raise OSError(errno.ENOSPC, "No space left on device")

        def flush(self):
            pass

        def close(self):
            pass

    good = h.stream
    h.stream = Broken()
    try:
        for _ in range(5):
            lg.warning("повідомлення")                               # не кидає
        err = capsys.readouterr().err
        assert err.count("не вдається писати") == 1 and "Traceback" not in err
        h.stream = good
        lg.warning("знову")
        assert "відновлено" in capsys.readouterr().err
    finally:
        lg.removeHandler(h)
        h.close()
    assert "знову" in (tmp_path / "x.log").read_text(encoding="utf-8")

"""Плавна зупинка: джерело перестає генерувати, буфер дописується не довше тайм-ауту, решта лишається
в копії буфера на диску й дописується після старту."""
import asyncio
import logging

from tests.test_overflow_actions import _gen, _until
from tests.test_per_node_writes import NODE, NodeFlakyRepo


def test_shutdown_stops_producing_and_drains_everything(tmp_path, caplog):
    async def scenario():
        repo = NodeFlakyRepo()
        gen, _, _, _ = _gen(repo, tmp_path, docs_per_second=6000)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.3)
        with caplog.at_level(logging.INFO):
            res = await gen.shutdown(timeout=5)
        generated = gen.generated
        await asyncio.sleep(0.2)
        task.cancel()
        assert gen.generated == generated                 # нових рядків після зупинки немає
        assert res.left_in_memory == 0 and not res.timed_out and res.journal_ok
        assert await repo.count() == generated
        assert not list((tmp_path / "buffer").glob("*.jsonl"))
        assert any("дописано" in r.getMessage() and "лишилось на диску 0" in r.getMessage() for r in caplog.records)
    asyncio.run(scenario())


def test_shutdown_timeout_leaves_rows_on_disk_and_next_start_writes_them(tmp_path):
    async def scenario():
        repo = NodeFlakyRepo()
        gen, _, _, _ = _gen(repo, tmp_path, docs_per_second=6000)
        task = asyncio.create_task(gen.run())
        await asyncio.sleep(0.2)
        repo.down = {NODE}
        await asyncio.sleep(0.3)
        res = await gen.shutdown(timeout=0.3)
        task.cancel()
        await asyncio.sleep(0.05)
        assert res.timed_out and res.left_in_memory > 0 and res.written >= 0
        assert list((tmp_path / "buffer").glob("*.jsonl"))
        generated = gen.generated

        repo.down = set()                                 # новий старт: вузол повернувся
        gen2, _, _, _ = _gen(repo, tmp_path, docs_per_second=0)
        task2 = asyncio.create_task(gen2.run())
        assert await _until(lambda: gen2.generated > 0 and gen2.pending == 0, timeout=10)
        task2.cancel()
        ids = {m.id for m in repo.all()}
        assert len(ids) == await repo.count() == generated  # нічого не втрачено й не задвоєно
    asyncio.run(scenario())


def test_app_lifespan_runs_graceful_shutdown(monkeypatch):
    from fastapi.testclient import TestClient
    import app as app_module
    calls = []
    monkeypatch.setattr(app_module, "GRACEFUL_TIMEOUT_S", 1.5)
    application = app_module.create_app(run_generator=True)
    gen = application.state.generator
    orig = gen.shutdown

    async def spy(timeout):
        calls.append(timeout)
        return await orig(timeout)
    gen.shutdown = spy
    with TestClient(application) as c:
        assert c.get("/api/generator").status_code == 200
    assert calls == [1.5] and gen._stopping

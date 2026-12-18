"""Backpressure для читання з БД: понад limit одночасних — одразу 503, а не черга, що росте без меж."""
import asyncio

import httpx

from adapters.inbound.load_shedding import ReadBulkhead


def _slow_app(delay: float):
    async def app(scope, receive, send):
        await asyncio.sleep(delay)
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})
    return app


def test_rejects_reads_over_the_limit_quickly_and_lets_others_through():
    class State:
        pass
    reg = State()
    mw = ReadBulkhead(_slow_app(2.0), limit=2, wait_s=0.2, registry=reg)   # запас: на завантаженій машині

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=mw), base_url="http://t") as c:
            return await asyncio.gather(*(c.get(f"/api/missions/{i}") for i in range(5)))

    rs = asyncio.run(scenario())
    codes = sorted(r.status_code for r in rs)
    assert codes == [200, 200, 503, 503, 503] and reg.read_bulkhead is mw
    bad = next(r for r in rs if r.status_code == 503)
    assert bad.headers["retry-after"] == "1" and "перевантажена" in bad.json()["detail"]
    assert mw.snapshot() == {"limit": 2, "wait_s": 0.2, "in_flight": 0, "accepted": 2, "rejected": 3}


def test_writes_search_and_other_paths_are_not_limited():
    mw = ReadBulkhead(_slow_app(0.2), limit=1, wait_s=0.05)

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=mw), base_url="http://t") as c:
            return await asyncio.gather(c.post("/api/missions", json={}), c.post("/api/missions", json={}),
                                        c.get("/api/search?q=x"), c.get("/api/search?q=y"), c.get("/api/stats"))

    assert all(r.status_code == 200 for r in asyncio.run(scenario()))


def test_load_shedding_endpoint():
    from fastapi.testclient import TestClient

    from app import create_app
    with TestClient(create_app(run_generator=False)) as client:
        _check_endpoint(client)


def _check_endpoint(client):
    client.get("/api/missions")
    d = client.get("/api/load-shedding").json()
    assert d["db_reads"]["limit"] == 12 and d["db_reads"]["accepted"] >= 1 and d["db_reads"]["rejected"] == 0
    assert d["search"]["limit"] == 16 and d["search"]["rejected"] == 0


def test_logs_endpoint_returns_real_log_lines_newest_first():
    """Журнал у UI — справжні рядки логу застосунку з рівнем, логером і фільтрами."""
    import logging

    from fastapi.testclient import TestClient

    from app import create_app
    with TestClient(create_app(run_generator=False)) as c:
        log = logging.getLogger("application.test_logs")
        log.setLevel(logging.INFO)
        log.info("Перший рядок zqxlog")
        log.warning("Другий рядок zqxlog")
        items = c.get("/api/logs", params={"q": "zqxlog"}).json()["items"]
        assert [i["message"] for i in items] == ["Другий рядок zqxlog", "Перший рядок zqxlog"]
        assert items[0]["level"] == "WARNING" and items[0]["logger"] == "application.test_logs"
        warn = c.get("/api/logs", params={"q": "zqxlog", "level": "WARNING"}).json()["items"]
        assert [i["message"] for i in warn] == ["Другий рядок zqxlog"]
        last = c.get("/api/logs").json()["last"]
        log.info("Третій zqxlog")
        assert [i["message"] for i in c.get("/api/logs", params={"after": last, "q": "zqxlog"}).json()["items"]] \
            == ["Третій zqxlog"]

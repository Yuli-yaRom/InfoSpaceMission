"""Інтеграційні тести на справжньому стеку: застосунок, Citus (координатор + 3 воркери), Elasticsearch, Redis.

За замовчуванням пропускаються. Запуск — у мережі docker compose, поки стек працює:

    ./scripts/integration_tests.sh

Тести створюють власні місії з унікальним маркером і видаляють їх наприкінці (DELETE /api/missions/{id}),
решту даних не чіпають. Змінні:
    INTEGRATION_API_URL   — адреса застосунку, напр. http://app:8000
    INTEGRATION_DB_DSN    — координатор, напр. postgresql://space:space@citus-coordinator:5432/space
    INTEGRATION_ES_URL    — Elasticsearch, напр. http://elasticsearch:9200
"""
import asyncio
import os
import time
import uuid

import pytest

API = os.getenv("INTEGRATION_API_URL")
DSN = os.getenv("INTEGRATION_DB_DSN")
ES = os.getenv("INTEGRATION_ES_URL", "http://elasticsearch:9200")
ES_INDEX = "missions-v2"

pytestmark = pytest.mark.skipif(not (API and DSN), reason="інтеграційні тести: задайте INTEGRATION_API_URL і "
                                                          "INTEGRATION_DB_DSN (scripts/integration_tests.sh)")

httpx = pytest.importorskip("httpx")
asyncpg = pytest.importorskip("asyncpg")


def _marker() -> str:
    # Слово, якого гарантовано немає в згенерованих даних; закінчується цифрою — стемер english його не змінює
    return "zqx" + uuid.uuid4().hex[:12] + "7"


@pytest.fixture
def api():
    created = []
    with httpx.Client(base_url=API, timeout=60) as c:
        c.created = created
        yield c
        for mission_id in created:
            c.delete(f"/api/missions/{mission_id}")


def _create(api, marker, **over):
    body = {"name": f"Integration {marker}", "type": "PROBE", "agency_id": "NASA", "celestial_body_id": "europa",
            "launch_year": 2031, "description": f"Інтеграційний тест {marker}",
            "report": f"Integration test probe {marker} studies the icy crust"}
    body.update(over)
    r = api.post("/api/missions", json=body)
    assert r.status_code in (200, 201), r.text
    mission = r.json()
    api.created.append(mission["id"])
    return mission


def _wait_indexed(mission_id, timeout=15.0):
    """Документ з'являється в пошуку ES після refresh (refresh_interval ~1 с). Чекаємо напряму в ES, а не
    повторними запитами через API: перший же запит до refresh закешував би порожню відповідь у Redis
    (кеш пошуку живе 5 хв і не скидається при кожному записі — інакше генератор знищував би його щосекунди)."""
    deadline = time.monotonic() + timeout
    with httpx.Client(base_url=ES, timeout=10) as es:
        while time.monotonic() < deadline:
            r = es.post(f"/{ES_INDEX}/_count", json={"query": {"ids": {"values": [mission_id]}}})
            if r.status_code == 200 and r.json()["count"] == 1:
                return
            time.sleep(0.3)
    pytest.fail(f"місія {mission_id} не з'явилась у пошуку Elasticsearch за {timeout} с")


def _search(api, q):
    r = api.get("/api/search", params={"q": q})
    assert r.status_code == 200, r.text
    return r.json()


async def _placement(mission_id):
    """Куди Citus розподіляє цей id (функція хешу ключа розподілу) і на якому вузлі лежить рядок фактично."""
    conn = await asyncpg.connect(DSN)
    try:
        shard_id = await conn.fetchval(
            "SELECT get_shard_id_for_distribution_column('missions', $1::text)", mission_id)
        node = await conn.fetchrow(
            "SELECT n.nodename, n.nodeport FROM pg_dist_placement p JOIN pg_dist_node n USING (groupid) "
            "WHERE p.shardid = $1", shard_id)
        shards = [r["shardid"] for r in await conn.fetch(
            "SELECT shardid FROM pg_dist_shard WHERE logicalrelid = 'missions'::regclass")]
        workers = await conn.fetch(
            "SELECT nodename, nodeport FROM pg_dist_node WHERE noderole = 'primary' AND groupid > 0 "
            "ORDER BY nodename")
    finally:
        await conn.close()

    user_part = DSN.split("://", 1)[1].split("@", 1)[0]
    db = DSN.rsplit("/", 1)[1]
    found = {}
    for w in workers:
        wconn = await asyncpg.connect(f"postgresql://{user_part}@{w['nodename']}:{w['nodeport']}/{db}")
        try:
            # Прямо на воркері: таблиця шарда missions_<shardid> є лише на вузлі, що його тримає (з pg_class
            # Citus її ховає, тож перевіряємо кожен шард за іменем)
            n = 0
            for s in shards:
                if await wconn.fetchval("SELECT to_regclass($1) IS NOT NULL", f"missions_{s}"):
                    n += await wconn.fetchval(f"SELECT count(*) FROM missions_{s} WHERE id = $1", mission_id)
            found[w["nodename"]] = n
        finally:
            await wconn.close()
    return shard_id, node["nodename"], found


def test_write_goes_through_shard_key_to_the_right_worker(api):
    mission = _create(api, _marker())
    shard_id, expected_node, found = asyncio.run(_placement(mission["id"]))
    assert found[expected_node] == 1, (shard_id, expected_node, found)        # рядок там, куди веде хеш id
    assert sum(found.values()) == 1, found                                    # і лише там — без копій
    # Через координатор рядок читається за id
    assert api.get(f"/api/missions/{mission['id']}").json()["name"] == mission["name"]


def test_search_finds_unique_marker_with_highlight(api):
    marker = _marker()
    mission = _create(api, marker)
    _wait_indexed(mission["id"])
    data = _search(api, marker)
    assert data["total"] == 1 and data["cache"] == "MISS"
    assert _search(api, marker)["cache"] == "HIT"                             # другий раз — з Redis
    hit = data["items"][0]
    assert hit["mission"]["id"] == mission["id"]
    assert marker in " ".join(sum(hit["highlights"].values(), [])).lower()


def test_search_for_unknown_marker_is_empty_not_error(api):
    r = api.get("/api/search", params={"q": _marker()})
    assert r.status_code == 200
    assert r.json()["total"] == 0 and r.json()["items"] == []
    recent = api.get("/api/search/recent", params={"limit": 5}).json()
    assert recent[0]["status"] == "Пусто"


def test_deleted_mission_disappears_from_db_and_search(api):
    marker = _marker()
    mission = _create(api, marker)
    _wait_indexed(mission["id"])
    assert _search(api, marker)["total"] == 1
    assert api.delete(f"/api/missions/{mission['id']}").status_code == 200
    api.created.remove(mission["id"])
    assert api.get(f"/api/missions/{mission['id']}").status_code == 404
    assert api.get("/api/search", params={"q": marker}).json()["total"] == 0

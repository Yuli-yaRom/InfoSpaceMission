"""tools/latency_test.py: відкритий цикл з заданою частотою, перцентилі, помилки й частка кешу."""
import asyncio

import httpx

from tools.latency_test import LatencyTest, _percentile


def test_percentiles():
    ms = sorted(float(i) for i in range(1, 101))
    assert _percentile(ms, 50) == 50.0 and _percentile(ms, 95) == 95.0 and _percentile(ms, 99) == 99.0
    assert _percentile([], 50) is None


def test_open_loop_rate_errors_and_cache_share():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path.endswith("/details"):
            return httpx.Response(503, json={"detail": "worker down"})
        if request.url.path == "/api/search":
            return httpx.Response(200, json={"cache": "HIT" if len(calls) % 2 else "MISS"})
        return httpx.Response(200, json={})

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url="http://t") as c:
            t = LatencyTest(c, ["a", "b"], ["jim-lovell"], ["search", "mission", "details", "list", "astronaut"],
                            cold=True)
            achieved = await t.run(rps=100, duration=0.5)
            return t, achieved

    t, achieved = asyncio.run(scenario())
    s = t.summary()
    assert 80 <= achieved <= 120 and 45 <= len(calls) <= 55
    assert s["details"]["ok"] == 0 and s["details"]["errors"] > 0 and "503" in t.last_error
    assert s["mission"]["ok"] > 0 and s["усі"]["p95"] is not None
    assert t.searches > 0 and 0 < t.cache_hits < t.searches


def test_cold_search_keeps_the_query_words_and_varies_only_the_cache_key():
    """Пошук вимагає всіх слів: --cold не може дописувати слово, інакше результат порожній і нечесно швидкий."""
    from tools.latency_test import _WORDS, LatencyTest
    t = LatencyTest(None, ["a"], ["x"], ["search"], cold=True)
    keys = set()
    for _ in range(20):
        path, params = t._request("search")
        assert all(w in _WORDS for w in params["q"].split()) and len(params["q"].split()) == 2
        assert params["year_to"] > 2025
        keys.add((params["q"], params["year_to"]))
    assert len(keys) > 15

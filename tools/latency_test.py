"""Навантажувальний тест латентності API: задана кількість запитів за секунду (RPS), p50/p95/p99.

Відкритий цикл: запити відправляються рівномірно з частотою RPS незалежно від того, чи встигли попередні
(як приходять справжні користувачі). Тож коли система не встигає, це видно як ріст латентності, а не як
непомітне зниження частоти запитів.

    docker compose exec app python -m tools.latency_test --rps 10 50 100 --duration 30
    docker compose exec app python -m tools.latency_test --rps 50 --kinds search --cold --label "пошук без кешу"

Види запитів (--kinds, за замовчуванням усі по черзі):
    search    GET /api/search?q=…           — Redis → Elasticsearch (слова зі словника генератора)
    mission   GET /api/missions/{id}        — Citus, один шард за ключем розподілу
    details   GET /api/missions/{id}/details — місія + агентство + тіло + екіпаж (колокований JOIN)
    list      GET /api/missions?body=…&year_from=…&year_to=… — фільтри, сторінка 20, усі шарди
    astronaut GET /api/astronauts/{id}       — профіль і перша сторінка місій (JOIN на всіх шардах)

--cold додає до кожного пошукового запиту year_to з випадковим роком у майбутньому: результат той самий
(усі місії раніші), але ключ кешу новий — так міряється Elasticsearch без кешу Redis. Не випадкове слово:
пошук вимагає всіх слів запиту, тож зайве слово давало б порожній (і тому швидкий) результат. Без --cold частина запитів повторюється й іде з кешу.

Результат друкується таблицею (markdown) і дописується в logs/latency.jsonl разом зі станом генератора.
"""
import argparse
import asyncio
import json
import math
import os
import random
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional

import httpx

APP_URL = os.getenv("APP_URL", "http://localhost:8000")
OUT = os.getenv("LATENCY_FILE", "logs/latency.jsonl")
KINDS = ["search", "mission", "details", "list", "astronaut"]

# Слова зі звітів генератора (adapters/outbound/fake_generator.py) — пошук справді щось знаходить
_WORDS = ["landed", "landing", "crater", "orbit", "mapping", "descent", "soil", "methane", "regolith", "rock",
          "sample", "terrain", "radar", "atmosphere", "dust", "storm", "solar", "ice", "water", "sulphur",
          "basalt", "volcanic", "organic", "molecules", "sediments", "carbon", "rover", "orbiter", "lander",
          "probe", "crew", "mars", "venus", "moon", "spectrometers", "cameras", "engineers"]
_BODIES = ["mars", "moon", "venus"]


def _percentile(sorted_ms: List[float], p: float) -> Optional[float]:
    if not sorted_ms:
        return None
    k = min(len(sorted_ms) - 1, max(0, math.ceil(p / 100 * len(sorted_ms)) - 1))   # nearest-rank
    return round(sorted_ms[k], 1)


class LatencyTest:
    def __init__(self, client: httpx.AsyncClient, ids: List[str], astronauts: List[str], kinds: List[str],
                 cold: bool):
        self.c, self.ids, self.astronauts, self.kinds, self.cold = client, ids, astronauts, kinds, cold
        self.results: Dict[str, List[float]] = {k: [] for k in kinds}
        self.errors: Dict[str, int] = {k: 0 for k in kinds}
        self.cache_hits = 0
        self.searches = 0
        self.last_error: Optional[str] = None

    def _request(self, kind: str) -> tuple:
        if kind == "search":
            q = " ".join(random.sample(_WORDS, 2))
            if self.cold:
                return "/api/search", {"q": q, "year_to": random.randint(2100, 99_999)}
            return "/api/search", {"q": q}
        if kind == "mission":
            return f"/api/missions/{random.choice(self.ids)}", None
        if kind == "details":
            return f"/api/missions/{random.choice(self.ids)}/details", None
        if kind == "list":
            y = random.randint(1960, 2025)
            return "/api/missions", {"body": random.choice(_BODIES), "year_from": y, "year_to": y + 5, "limit": 20}
        return f"/api/astronauts/{random.choice(self.astronauts)}", {"limit": 10}

    async def _one(self, kind: str) -> None:
        path, params = self._request(kind)
        t = time.perf_counter()
        try:
            r = await self.c.get(path, params=params)
            ms = (time.perf_counter() - t) * 1000
            if r.status_code != 200:
                self.errors[kind] += 1
                self.last_error = f"{kind}: HTTP {r.status_code}"
                return
            if kind == "search":
                self.searches += 1
                self.cache_hits += r.json().get("cache") == "HIT"
            self.results[kind].append(ms)
        except Exception as e:  # noqa: BLE001 — тайм-аут, обрив: рахуємо як помилку й ідемо далі
            self.errors[kind] += 1
            self.last_error = f"{kind}: {type(e).__name__}"

    async def run(self, rps: float, duration: float) -> float:
        tasks = set()
        interval = 1.0 / rps
        start = time.perf_counter()
        i = 0
        while True:
            due = start + i * interval
            if due - start >= duration:
                break
            delay = due - time.perf_counter()
            if delay > 0:
                await asyncio.sleep(delay)
            task = asyncio.create_task(self._one(self.kinds[i % len(self.kinds)]))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
            i += 1
        sent_for = time.perf_counter() - start
        if tasks:
            await asyncio.wait(tasks, timeout=60)
        return i / sent_for

    def summary(self) -> Dict[str, dict]:
        out = {}
        everything: List[float] = []
        for k in self.kinds:
            ms = sorted(self.results[k])
            everything += ms
            out[k] = {"ok": len(ms), "errors": self.errors[k], "p50": _percentile(ms, 50),
                      "p95": _percentile(ms, 95), "p99": _percentile(ms, 99),
                      "max": round(ms[-1], 1) if ms else None}
        everything.sort()
        out["усі"] = {"ok": len(everything), "errors": sum(self.errors.values()), "p50": _percentile(everything, 50),
                      "p95": _percentile(everything, 95), "p99": _percentile(everything, 99),
                      "max": round(everything[-1], 1) if everything else None}
        return out


async def _sample_ids(client: httpx.AsyncClient, n: int) -> List[str]:
    """Випадкові id з усієї таблиці: напряму з БД (TABLESAMPLE), якщо є DATABASE_URL, інакше — зі списку API."""
    url = os.getenv("DATABASE_URL")
    if url:
        from adapters.outbound.sql_mission_repository import SqlMissionRepository
        repo = SqlMissionRepository(url)
        try:
            ids = await repo.sample_ids(n)
        finally:
            await repo.close()
        if ids:
            return ids
    r = await client.get("/api/missions", params={"limit": 100})
    return [m["id"] for m in r.json()["items"]]


def _fmt(v) -> str:
    return "–" if v is None else (f"{v:,.1f}".replace(",", " ") if isinstance(v, float) else str(v))


def _print_table(rps: float, achieved: float, summary: Dict[str, dict], hit_pct: Optional[float]) -> None:
    print(f"\n### {rps:g} RPS (фактично відправлено {achieved:.1f}/с)"
          + (f", пошук з кешу Redis: {hit_pct:.0f} %" if hit_pct is not None else ""))
    print("| Запит | Успішно | Помилок | p50, мс | p95, мс | p99, мс | max, мс |")
    print("|---|---|---|---|---|---|---|")
    for k, s in summary.items():
        print(f"| {k} | {s['ok']} | {s['errors']} | {_fmt(s['p50'])} | {_fmt(s['p95'])} | {_fmt(s['p99'])} | "
              f"{_fmt(s['max'])} |")


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rps", type=float, nargs="+", default=[10.0])
    ap.add_argument("--duration", type=float, default=30.0, help="секунд на кожне значення RPS")
    ap.add_argument("--kinds", nargs="+", choices=KINDS, default=KINDS)
    ap.add_argument("--cold", action="store_true", help="пошук без кешу Redis (унікальні запити)")
    ap.add_argument("--label", default="")
    ap.add_argument("--warmup", type=float, default=3.0, help="секунд прогріву перед кожним заміром (не рахуються)")
    args = ap.parse_args()

    limits = httpx.Limits(max_connections=500, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=APP_URL, timeout=30, limits=limits) as c:
        ids = await _sample_ids(c, 2000)
        astronauts = [h["astronaut"]["id"] for h in (await c.get("/api/astronauts")).json()["items"]] \
            if "astronaut" in args.kinds else []
        gen = (await c.get("/api/generator")).json()
        gen_note = ("пауза" if gen["state"] == "paused" else
                    f"{gen['state']}, {'максимум' if gen['settings']['max_speed'] else gen['settings']['docs_per_second']} р/с")
        print(f"Застосунок {APP_URL}; id для читання: {len(ids)}; генератор: {gen_note}; "
              f"види: {', '.join(args.kinds)}{'; пошук без кешу' if args.cold else ''}")
        for rps in args.rps:
            if args.warmup:
                await LatencyTest(c, ids, astronauts, args.kinds, args.cold).run(rps, args.warmup)
            t = LatencyTest(c, ids, astronauts, args.kinds, args.cold)
            achieved = await t.run(rps, args.duration)
            summary = t.summary()
            hit_pct = 100 * t.cache_hits / t.searches if t.searches else None
            _print_table(rps, achieved, summary, hit_pct)
            if t.last_error:
                print(f"Остання помилка: {t.last_error}")
            os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)
            with open(OUT, "a", encoding="utf-8") as f:
                f.write(json.dumps({"at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                                    "label": args.label, "rps": rps, "achieved_rps": round(achieved, 1),
                                    "duration_s": args.duration, "kinds": args.kinds, "cold": args.cold,
                                    "generator": gen_note, "search_cache_hit_pct": hit_pct,
                                    "summary": summary}, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    asyncio.run(main())

"""Серія замірів запису для docs/load_testing.md (розділи 4.1–4.3 і 7): усе підряд, без участі людини.

Запускається всередині контейнера застосунку, тож працює саме з тією БД, до якої підключений цей застосунок
(див. scripts/benchmark_suite.sh — він піднімає окремий проєкт compose з порожніми томами):

    docker compose -p infospace-bench exec app python -m tools.benchmark_suite --plan cluster --minutes 30

Плани:
  single   — 1 вузол: 30 хв на максимумі без ES → пауза 3 хв → 5 хв знову (питання 4.2)
  cluster  — 3 воркери: те саме, а далі модифікації під навантаженням (по 10 хв: без модифікацій,
             UPDATE 500/с + DELETE 100/с, + масовий UPDATE кожні 10 с), потім повне видалення й 30 хв з ES

Кожен замір — звичайний замір застосунку (POST /api/benchmarks): результат видно в UI («Заміри») і в
logs/benchmarks.jsonl. Підсумок серії дописується в logs/benchmark_suite.jsonl і друкується таблицями.
"""
import argparse
import json
import os
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional

import httpx

APP_URL = os.getenv("APP_URL", "http://localhost:8000")
OUT = os.getenv("SUITE_FILE", "logs/benchmark_suite.jsonl")
# Повне видалення перед прогоном з ES — лише якщо серія почалась з (майже) порожньої БД: так скрипт,
# випадково запущений на робочому кластері, не зітре дані. Початкові місії-приклади — кілька десятків рядків
EMPTY_DB_MAX_ROWS = 1000
BASE = {"batch_size": 1000, "writers": 4, "index_search": False, "updates_per_second": 0,
        "deletes_per_second": 0, "bulk_update_every_s": 0}


class Suite:
    def __init__(self, client: httpx.Client, minutes: float, topology: str):
        self.c, self.minutes, self.topology = client, minutes, topology
        self.rows: List[dict] = []
        self.start_rows: Optional[int] = None
        self.short = False          # --short: коротка серія для обмеженого часу

    def log(self, msg: str) -> None:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)

    def generator(self, **settings) -> dict:
        r = self.c.put("/api/generator", json={**BASE, "max_speed": False, "docs_per_second": 0, **settings})
        r.raise_for_status()
        return r.json()

    def wait_ready(self) -> None:
        """Застосунок відповідає і перший точний count(*) завершився (на порожній таблиці — миттєво)."""
        for _ in range(600):
            try:
                s = self.c.get("/api/stats").json()
                if s["counted_at"] and not s["counting"]:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(2)
        raise RuntimeError("застосунок не готовий за 20 хв")

    def bench(self, label: str, minutes: float, **settings) -> dict:
        """Налаштування генератора задаються до старту (на час заміру вони заблоковані), потім замір."""
        self.generator(**settings)
        before = self.c.get("/api/generator").json()
        self.log(f"Замір «{label}», {minutes:g} хв, налаштування {settings or 'базові'}")
        r = self.c.post("/api/benchmarks", json={"label": label, "duration_s": int(minutes * 60),
                                                  "max_speed": True, "docs_per_second": 5000})
        r.raise_for_status()
        run_id = r.json()["id"]
        while True:
            time.sleep(10)
            cur = self.c.get("/api/benchmarks/current").json()
            if not cur or cur.get("id") != run_id:
                break
        run = next(b for b in self.c.get("/api/benchmarks").json() if b["id"] == run_id)
        after = self.c.get("/api/generator").json()
        secs = max(run["duration_s"], 1)
        row = {"label": label, "topology": run["topology"], "minutes": round(secs / 60, 1),
               "inserted": run["inserted"], "avg_rate": run["avg_rate"], "first_min": run["first_min_rate"],
               "last_min": run["last_min_rate"], "change_pct": run["change_pct"], "p50_ms": run["p50_batch_ms"],
               "p95_ms": run["p95_batch_ms"], "size_end": run["size_end"], "rows_end": run["rows_end"],
               "updates_per_s": round((after["updated"] - before["updated"]) / secs, 1),
               "deletes_per_s": round((after["deleted"] - before["deleted"]) / secs, 1),
               "bulk_updates": after["bulk_updates"] - before["bulk_updates"],
               "failed_attempts": run["failed_attempts"], "series": run["series"], "settings": settings}
        self.log(f"  → середня {row['avg_rate']} р/с, перша хв {row['first_min']}, остання {row['last_min']}, "
                 f"зміна {row['change_pct']} %, p95 пачки {row['p95_ms']} мс, рядків {row['rows_end']}")
        self.rows.append(row)
        with open(OUT, "a", encoding="utf-8") as f:
            f.write(json.dumps({"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **row},
                               ensure_ascii=False) + "\n")
        return row

    def pause(self, minutes: float) -> None:
        self.generator()
        self.log(f"Пауза {minutes:g} хв")
        time.sleep(minutes * 60)

    def delete_all(self) -> bool:
        if self.start_rows is None or self.start_rows > EMPTY_DB_MAX_ROWS:
            self.log(f"Повне видалення ПРОПУЩЕНО: серія почалась не з порожньої БД ({self.start_rows} рядків). "
                     "Дані не чіпаємо; наступний прогін іде на наявній таблиці")
            return False
        self.generator()
        r = self.c.delete("/api/data/all", params={"confirm": "yes"}, timeout=3600)
        r.raise_for_status()
        self.c.post("/api/data/vacuum", params={"full": "false"}, timeout=3600)
        self.log(f"Повне видалення: {r.json()['deleted_rows']} рядків, VACUUM")
        return True

    # ---------- Плани ----------
    def plan_single(self) -> None:
        self.bench(f"{self.topology}, без ES, {self.minutes:g} хв", self.minutes)
        self.pause(3)
        self.bench(f"{self.topology}, після паузи 3 хв", 5)

    def plan_cluster(self) -> None:
        self.plan_single()
        if not self.short:
            self.bench("без модифікацій (база для порівняння)", 10)
            self.bench("UPDATE 500/с + DELETE 100/с", 10, updates_per_second=500, deletes_per_second=100)
        self.bench("UPDATE 500/с + DELETE 100/с + масовий UPDATE кожні 10 с", 10,
                   updates_per_second=500, deletes_per_second=100, bulk_update_every_s=10)
        fresh = self.delete_all()
        es_minutes = self.minutes / 2 if self.short else self.minutes
        self.bench(f"{self.topology}, з ES, {es_minutes:g} хв" + ("" if fresh else " (непорожня таблиця)"),
                   es_minutes, index_search=True)


def _fmt(v, unit="") -> str:
    if v is None:
        return "–"
    if isinstance(v, float):
        v = round(v) if abs(v) >= 100 else round(v, 1)
    return f"{v:,}".replace(",", " ") + unit


def _size(b: Optional[int]) -> str:
    return "–" if b is None else f"{b / 1024 ** 3:.1f} ГБ"


def print_tables(rows: List[dict]) -> None:
    print("\n| Прогін | Топологія | Хв | Записано | Середня, р/с | Перша хв | Остання хв | Зміна | p95 пачки, мс | "
          "UPDATE/с | DELETE/с | Розмір |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['label']} | {r['topology']} | {r['minutes']} | {_fmt(r['inserted'])} | {_fmt(r['avg_rate'])} | "
              f"{_fmt(r['first_min'])} | {_fmt(r['last_min'])} | {_fmt(r['change_pct'], ' %')} | {_fmt(r['p95_ms'])} | "
              f"{_fmt(r['updates_per_s'])} | {_fmt(r['deletes_per_s'])} | {_size(r['size_end'])} |")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--plan", choices=["single", "cluster"], required=True)
    ap.add_argument("--minutes", type=float, default=30)
    ap.add_argument("--short", action="store_true",
                    help="коротка серія: одна модифікація замість трьох, з ES — половина тривалості (~1 год)")
    args = ap.parse_args()
    with httpx.Client(base_url=APP_URL, timeout=60) as c:
        suite = Suite(c, args.minutes, os.getenv("TOPOLOGY_NAME", args.plan))
        suite.short = args.short
        suite.wait_ready()
        stats = c.get("/api/stats").json()
        suite.start_rows = stats["total_documents"]
        suite.log(f"Старт серії «{args.plan}»: у БД {stats['total_documents']} рядків, топологія {suite.topology}")
        try:
            getattr(suite, f"plan_{args.plan}")()
        finally:
            suite.generator()          # генератор — на паузу, що б не сталося
            print_tables(suite.rows)


if __name__ == "__main__":
    main()

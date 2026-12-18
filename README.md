# InfoSpaceMission

Інформаційна система про космічні місії (FastAPI, гексагональна архітектура).
Схема архітектури (сервіси, сховища, запасні шляхи при відмовах) — [docs/architecture.svg](docs/architecture.svg)
(джерело — `docs/architecture.dot`, рендер: `dot -Tsvg docs/architecture.dot -o docs/architecture.svg`).
Топологія БД, ключ шардування, map-reduce, пошук і кеш — у [docs/db_topology.md](docs/db_topology.md).
Навантажувальне тестування, видалення даних і відключення шарда без втрати даних — у
[docs/load_testing.md](docs/load_testing.md); шард на іншому комп'ютері — [docs/multi_host.md](docs/multi_host.md);
відмови, гарантії й резервні копії — [docs/resilience.md](docs/resilience.md);
перенесення в іншу БД або на інший сервер — [docs/migration.md](docs/migration.md);
ORM-моделі та зв'язки — [docs/orm.md](docs/orm.md);
репліка воркера і перемикання — [docs/replication.md](docs/replication.md);
шпаргалка для захисту (цифри, порядок демо, питання) — [docs/defense.md](docs/defense.md);
вузькі місця, латентність і масштабування — [docs/bottlenecks.md](docs/bottlenecks.md).

## Сховища

| Сховище | Роль | Адаптер |
|---|---|---|
| **PostgreSQL + Citus** | Основне сховище; координатор + 3 воркери, 3 шарди за хешем `id` (по одному на воркер) (п. 13). Екіпажі `mission_crew` колоковані з місіями, астронавти — reference table ([docs/orm.md](docs/orm.md)) | `adapters/outbound/sql_mission_repository.py`, `citus_cluster.py`, `citus_sharding_adapter.py` |
| **Elasticsearch** | Повнотекстовий пошук (`english`-аналізатор, підсвічування), схожі місії, біографії астронавтів (п. 15) | `adapters/outbound/elasticsearch_adapter.py` |
| **Redis** | Кеш пошуку `search:<hash>` (ключ — терми аналізатора `english`: словоформи й порядок слів не важать) і рекомендацій (TTL 5 хв), останні запити (п. 15) | `adapters/outbound/redis_adapter.py` |

Запис: `POST /api/missions` → Citus (через координатор) → індексація в Elasticsearch.
Пошук: Redis → (промах) → Elasticsearch → запис у Redis.
Map-reduce (п. 14): паралельно напряму до кожного воркера → злиття в Python → перевірка через координатор.

Без змінних `DATABASE_URL` / `CITUS_WORKERS` / `ES_URL` / `REDIS_URL` застосунок використовує адаптери
в пам'яті та імітацію кластера на 3 вузли (`adapters/outbound/in_memory_*.py`) — для тестів і розробки без Docker.

## Запуск

```bash
docker compose up --build      # UI та API: http://localhost:8000, Swagger: /docs
```

Пам'ять розрахована на Docker Desktop з ~20 ГБ (Settings → Resources): воркерам по 1,5 ГБ
`shared_buffers`, координатору 0,5 ГБ, Elasticsearch 4 ГБ heap. На слабшій машині зменште в `.env`:
`PG_WORKER_SHARED_BUFFERS=256MB`, `PG_COORDINATOR_SHARED_BUFFERS=128MB`, `PG_EFFECTIVE_CACHE_SIZE=2GB`,
`ES_HEAP=1g` (також `PG_WORK_MEM`, `PG_MAINTENANCE_WORK_MEM`, `PG_MAX_WAL_SIZE`, для одного вузла
`PG_SINGLE_SHARED_BUFFERS`).

Схема таблиці змінилася (колонка `report`, розподілена таблиця), тож якщо раніше запускали старий
`docker-compose.yml`, видаліть старі томи: `docker compose down -v`.

Локально без Docker:

```bash
pip install -r requirements.txt
python app.py
pytest
```

### Тести

- `pytest` — модульні й API-тести на адаптерах у пам'яті (без Docker; змінні БД навмисно прибираються,
  `tests/conftest.py`). Серед них: пошук за унікальним маркером, порожній пошук через API — 200 і «Пусто»,
  а не 500.
- `./scripts/integration_tests.sh` — інтеграційні тести на справжньому стеку (`docker compose up -d`):
  - місія, записана через API, лежить на тому воркері, куди її веде хеш `id`
    (`get_shard_id_for_distribution_column`), і лише там — перевірка прямим підключенням до кожного воркера;
  - Elasticsearch знаходить унікальний маркер рівно в одній місії з підсвічуванням, другий запит — з Redis;
  - пошук за неіснуючим маркером — 200 і порожньо;
  - видалена місія зникає і з БД, і з пошуку.

  Тести створюють і видаляють лише власні місії, решту даних не чіпають.

## Навантаження й відмовостійкість

| Що | Де |
|---|---|
| Генератор: N рядків/с, «максимум», пауза, пачки через `COPY`, паралельні записувачі | вкладка «Навантаження», `PUT /api/generator` |
| Швидкість запису в часі, час пачки, розмір БД, CSV | «Навантаження» → графіки, `GET /api/metrics`, `/api/metrics.csv` |
| Заміри фіксованої тривалості, порівняння топологій | «Навантаження» → «Заміри», `/api/benchmarks` |
| 1 вузол vs 3 воркери | `docker compose -f docker-compose.single.yml up --build` |
| Часткове / повне видалення, VACUUM | «Навантаження» → «Видалення даних», `python -m tools.data_admin` |
| Відключення шарда без втрати даних; запис на інші воркери триває (черга вузла) | вкладка «Відмовостійкість», `./scripts/outage_demo.sh citus-worker-2 60 2000` |
| Фонове читання з БД: повзунок, скільки читань виконується зараз, повторів ≤ 20 % | «Навантаження» → «Фонове читання з БД», `GET/PUT /api/reader` |
| Логи: рівні ERROR / WARNING / INFO / DEBUG з файлу налаштувань | `config/logging.yaml`, `LOG_LEVEL=DEBUG docker compose up -d app`, `logs/app.log` |
| Гаряча копія воркера (потокова реплікація) і перемикання на неї без втрат | `./scripts/replica.sh start / status / failover / failback`, [docs/replication.md](docs/replication.md) |
| Резервна копія та відновлення | `python -m tools.backup create`, `check`, `restore` |
| Латентність під навантаженням (p50/p95/p99 за видами запитів, фіксований RPS) | `docker compose exec app python -m tools.latency_test --rps 10 25 50 --duration 30`, `--cold` — пошук без кешу; `logs/latency.jsonl` |
| Серія 30-хвилинних замірів без нагляду (максимум, пауза, модифікації, з ES і без) на окремих порожніх томах | `./scripts/benchmark_suite.sh cluster [хвилин]`, `./scripts/benchmark_suite.sh single`; робочий стек зупиняється і повертається; `logs/benchmark_suite.jsonl` |
| Бонус: UPDATE/DELETE під навантаженням | «Генератор» → «Бонус» |
| Бонус: воркер на іншому комп'ютері | `docker-compose.remote-worker.yml`, «Шардінг» → «Ребалансувати шарди» |
| Міграція в іншу БД / на інший сервер | `python -m tools.migrate --target <адреса>` |

## API

- `GET  /api/missions?body=&type=&status=&year_from=&year_to=&order=desc|asc&limit=&offset=` — фільтри (SQL);
  сторінка — з Citus, кількість за фільтром — з Elasticsearch (`total_source: index`, точна до будь-якого числа),
  якщо ES недоступний — SQL з межею 10 000 (`total_exact: false` → «понад 10 000»). Сортування: рік, назва, id;
  `desc` — від нових до старих
- `GET  /api/missions/{id}` — картка місії; `/api/missions/{id}/details` — разом з агентством, тілом, екіпажем
  і посиланнями на трансляцію / 3D-модель (зв'язки ORM)
- `GET  /api/astronauts?q=` — пошук по біографіях астронавтів (Elasticsearch); без `q` — увесь довідник
- `GET  /api/astronauts/{id}?limit=&offset=` — профіль астронавта і його місії (JOIN `mission_crew` ⋈ `missions`)
- `GET/PUT /api/reader` — фонове читання з БД: швидкість, одночасних зараз, затримка, частка повторів
- `POST /api/missions` — створити місію
- `GET  /api/search?q=...` (+ ті самі фільтри і `order`) — пошук з підсвічуванням (усі слова запиту, з опечатками),
  `cache: HIT|MISS`, `took_ms`; кількість точна до 10 000. Понад 16 одночасних пошуків у ES — 503
  «перевантажено» з `Retry-After: 1`
- `GET  /api/search/sync`, `POST /api/search/reindex` — скільки місій чекає доіндексації; повна перебудова індексу
- `GET  /api/search/recent?limit=20` — останні запити зі статусом «Знайдено» / «Пусто»
- `GET  /api/missions/{id}/recommendations?limit=5` — схожі місії (Elasticsearch + Redis)
- `GET  /api/sharding/distribution` — розподіл рядків по шардах і вузлах
- `GET  /api/sharding/explain?body=mars` — план: один шард vs усі
- `GET  /api/mapreduce/decades`, `GET /api/mapreduce/terms` — власний map-reduce по шардах
- `GET  /api/stats`, `POST /api/stats/recount` — рядків у БД (лічильник / точний count), швидкість, розмір
- `GET/PUT /api/generator` — стан і налаштування генератора (швидкість, максимум, пауза, модифікації,
  `overflow_policy`); у стані — черги вузлів, вивантажене на диск / в `missions_overflow`, `overflow`, `journal_ok`
- `POST /api/generator/overflow {"action": "clear|disk|redistribute", "node": "...", "confirm": true}` — рішення
  адміністратора, коли черга вузла заповнила буфер ([docs/resilience.md](docs/resilience.md), розділ 5)
- `GET  /api/metrics?since=`, `GET /api/metrics.csv` — часовий ряд швидкості запису (і окремо по вузлах:
  `node_rates`, `node_queued`)
- `GET/POST /api/benchmarks`, `GET /api/benchmarks/current`, `POST /api/benchmarks/stop`, `DELETE /api/benchmarks/{id}`
- `GET  /api/data/preview?<фільтри>`, `DELETE /api/data?<фільтри>`, `DELETE /api/data/all?confirm=yes`,
  `POST /api/data/vacuum?full=`, `DELETE /api/missions/{id}` — видалення
- `GET  /api/logs?level=INFO&q=&after=&limit=` — справжні рядки логу застосунку (ті самі, що в `logs/app.log`), найновіші першими; їх показує «Журнал» на вкладці «Відмовостійкість»
- `GET  /api/cluster/health`, `GET /api/cluster/events`, `POST /api/resilience/snapshot`, `POST /api/resilience/check`
- `GET  /api/cluster/breakers` — запобіжники (circuit breaker) Redis і Elasticsearch: стан, помилок підряд, відхилено одразу
- `GET/POST /api/sharding/rebalance` — ребалансування шардів (після додавання вузла)

# ORM (п. 17)

ORM (object-relational mapping) — прошарок, який перетворює об'єкти Python на рядки таблиць і навпаки.
Використовуємо **SQLAlchemy 2 (async)**. Моделі — `adapters/outbound/orm_models.py`.

## Моделі та зв'язки

```mermaid
erDiagram
    agencies ||--o{ missions : "agency_id"
    celestial_bodies ||--o{ missions : "celestial_body_id"
    missions ||--o{ mission_crew : "mission_id (FK, ON DELETE CASCADE)"
    astronauts ||--o{ mission_crew : "astronaut_id (FK)"
    mission_crew {
        string mission_id PK
        string astronaut_id PK
        string role
        int position
        int launch_year
    }
    astronauts {
        string id PK
        string name
        string name_en
        string country
        string agency_id
        int birth_year
        text bio
    }
    missions {
        string id PK
        string name
        string type
        string status
        string agency_id
        string celestial_body_id
        int launch_year
        text description
        text report
        datetime created_at
    }
    agencies {
        string id PK
        string name
        string country
    }
    celestial_bodies {
        string id PK
        string name
        string kind
    }
```

| Можливість ORM | Де використано |
|---|---|
| Опис таблиць класами | `MissionRow`, `AgencyRow`, `CelestialBodyRow`, `AstronautRow`, `CrewRow` |
| Створення таблиць із моделей | `Base.metadata.create_all` у `init_schema` |
| Сесія і транзакція | `async_sessionmaker`, `session.begin()` |
| Додавання об'єктів | `add_all` у `save_many` |
| Вставити або оновити | `merge` для довідників у `init_schema` |
| Пошук за ключем, умови, сортування | `session.get`, `select(MissionRow).where(…).order_by(…)` |
| Зв'язки між об'єктами | `relationship`: `mission.agency`, `mission.celestial_body`, `mission.crew`, `crew.astronaut` |
| Завантаження зв'язків без N+1 | `selectinload` у `find_details` (екіпаж → астронавти — ланцюжок), `find_by_filters` |
| JOIN | `SqlAstronautRepository.missions_of`: `select(MissionRow, CrewRow.role).join(CrewRow, …)` |

ORM-моделі не виходять за межі адаптера: сервіси працюють з DTO (`to_dto`, `to_details`), тож гексагональна
архітектура зберігається, і ORM можна замінити, не змінюючи `application/`.

## Чому не все через ORM

- **Масовий запис генератора** — `COPY`: створювати об'єкт на кожен із мільйонів рядків значно повільніше.
- **Команди Citus, `VACUUM`, map-reduce по воркерах** — в ORM для них немає відповідників.

## Астронавти й екіпаж: зв'язок «багато-до-багатьох»

`(Астронавт)-[:БРАВ_УЧАСТЬ_У {роль}]->(Місія)` — таблиця зв'язку `mission_crew` (місія, астронавт, роль).
Тут зовнішні ключі **є**, і Citus виконує JOIN без пересилання рядків між вузлами:

| Таблиця | Тип у Citus | Чому |
|---|---|---|
| `astronauts` | reference table — повна копія на кожному вузлі | Маленький довідник: JOIN і перевірка ключа `astronaut_id` — локально на воркері |
| `mission_crew` | розподілена за `mission_id`, **колокована** з `missions` | Екіпаж лежить у тому самому шарді, що й місія: запис місії з екіпажем — одна транзакція в одному шарді, `ON DELETE CASCADE` — там само |

Індекси зовнішніх ключів:
- `mission_id` — перша колонка `PRIMARY KEY (mission_id, astronaut_id)`: «екіпаж місії» — пошук за індексом в одному шарді;
- `astronaut_id` — `ix_mission_crew_astronaut (astronaut_id, launch_year, mission_id)`: «місії астронавта» — у кожному
  шарді рядки вже впорядковані за роком, тож `ORDER BY … LIMIT 10` читає 10 рядків, а не всі місії астронавта.
  `launch_year` скопійовано з місії (рік запуску не змінюється), щоб сортування не потребувало JOIN.

План запиту профілю (`EXPLAIN`, справжній кластер):

```
Limit → Sort (злиття на координаторі)
  → Custom Scan (Citus Adaptive)  Task Count: 3
      → Task  Node: citus-worker-1
          → Limit → Nested Loop
              → Index Scan using ix_mission_crew_astronaut_102036 on mission_crew_102036 c
              → Memoize → Index Scan using missions_pkey_102032 on missions_102032 m
```

JOIN виконується на кожному воркері над його парою колокованих шардів; координатор лише зливає по 10 рядків з
кожного шарду. Ключі додає `citus_cluster.setup_citus` після розподілу таблиць (Citus не дозволяє ключ зі
звичайної таблиці на розподілену, а `create_all` створює таблиці звичайними). Генератор дає пілотованим місіям
1–4 астронавтів з довідника, тож профілі реальних астронавтів містять і згенеровані місії (`Gen-…`).

Обмеження: `tools/backup.py` і `tools/migrate.py` переносять лише `missions` — екіпажі в копію не потрапляють.

## Чому немає FOREIGN KEY на агентства й тіла

Citus не підтримує зовнішній ключ із розподіленої таблиці (`missions`) на звичайну, а перевірка ключа для кожного рядка
сповільнила б масовий запис. (Ключ можливий на *довідкову* таблицю Citus, reference table, але ціна для запису та сама.)
Тому зв'язок описано в ORM, а не в БД. Наслідок: цілісність гарантує не БД — місія
з невідомим агентством збережеться, і картка покаже лише його код. Порівняння чутливе до регістру (`mars`, не `Mars`).

## Як показати

1. Відкрити картку місії: замість `NASA` і `mars` видно повну назву агентства, країну, назву й вид тіла.
2. `GET /api/missions/{id}/details` (Swagger: http://localhost:8000/docs).
3. Таблиці в БД:
   ```bash
   docker compose exec citus-coordinator psql -U space -c "SELECT * FROM agencies"
   ```
4. Екіпаж: картка Apollo 11 → «Екіпаж» → профіль астронавта (вкладка «Астронавти»): біографія, посилання, місії.
   `GET /api/astronauts?q=walked on the Moon`, `GET /api/astronauts/jim-lovell`.
   ```bash
   docker compose exec citus-coordinator psql -U space -c "SELECT table_name, citus_table_type, colocation_id FROM citus_tables"
   ```
5. Тести: `docker compose exec app python -m pytest tests/test_orm.py tests/test_astronauts.py`.

"""Реальні місії з екіпажами (adapters/outbound/seed_data.py) — у будь-якій БД, порожній чи наповненій."""
import logging
from typing import List

from application.mission_ports import MissionRepositoryPort
from application.mission_services import MissionCommandService
from domain.mission_dtos import MissionDTO

log = logging.getLogger(__name__)


async def ensure_seed_missions(repo: MissionRepositoryPort, commands: MissionCommandService,
                               seeds: List[MissionDTO]) -> int:
    """Дописує місії, яких ще немає (id сталі), разом з екіпажем; повертає, скільки додано.
    Пошук за id — точкові запити в шарди, тож перевірка дешева навіть на сотнях мільйонів рядків."""
    present = {m.id for m in await repo.find_by_ids([s.id for s in seeds])}
    missing = [s for s in seeds if s.id not in present]
    if missing:
        # idempotent: якщо паралельний старт уже записав частину — пропускаємо їх, не падаємо
        await commands.ingest(missing, idempotent=True, restored=True)
        log.info("Додано реальні місії: %s", ", ".join(m.name for m in missing))
    return len(missing)

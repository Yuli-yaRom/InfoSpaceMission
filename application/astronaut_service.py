"""Астронавти: пошук по біографіях (Elasticsearch) і профіль із місіями (SQL, зв'язок mission_crew)."""
import logging
from typing import Optional

from application.links import astronaut_links
from application.mission_ports import AstronautRepositoryPort, AstronautSearchPort, AstronautUseCase
from domain.mission_dtos import (
    AstronautHitDTO, AstronautProfileDTO, AstronautSearchResultDTO,
)

log = logging.getLogger(__name__)


class AstronautService(AstronautUseCase):
    def __init__(self, repo: AstronautRepositoryPort, search: AstronautSearchPort):
        self._repo = repo
        self._search = search

    async def sync_index(self) -> int:
        """Довідник маленький (десятки записів), тож на старті індексується повністю; id сталі — без дублікатів."""
        astronauts = await self._repo.list_all()
        await self._search.index_many(astronauts)
        return len(astronauts)

    async def search(self, text: str, limit: int = 50) -> AstronautSearchResultDTO:
        if text.strip():
            res = await self._search.search(text, limit)
            log.info("Пошук астронавтів «%s» → %s (%d)", text, "Знайдено" if res.total else "Пусто", res.total)
        else:   # без запиту — увесь довідник з основної БД
            items = (await self._repo.list_all())[:limit]
            res = AstronautSearchResultDTO(total=len(items), items=[AstronautHitDTO(astronaut=a) for a in items])
        for hit in res.items:   # копія: об'єкти довідника можуть бути спільними
            hit.astronaut = hit.astronaut.model_copy(update={"links": astronaut_links(hit.astronaut)})
        return res

    async def profile(self, astronaut_id: str, limit: int = 10, offset: int = 0) -> Optional[AstronautProfileDTO]:
        a = await self._repo.get(astronaut_id)
        if a is None:
            return None
        missions = await self._repo.missions_of(astronaut_id, limit, offset)
        return AstronautProfileDTO(**a.model_dump(exclude={"links"}), links=astronaut_links(a), missions=missions)

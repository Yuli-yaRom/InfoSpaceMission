"""Адаптер пошукового індексу (Elasticsearch 8): повнотекстовий пошук і схожі місії (п. 15).

Маппінг: report/description — text з analyzer: english (стемінг: landing ≈ landed ≈ lands),
фільтри — keyword (з нормалізатором до нижнього регістру).
"""
from typing import Any, Dict, List, Optional

from elasticsearch import AsyncElasticsearch
from elasticsearch.helpers import async_bulk

from application.mission_ports import AstronautSearchPort, MissionSearchPort
from domain.mission_dtos import (
    AstronautDTO, AstronautHitDTO, AstronautSearchResultDTO, MissionDTO, MissionFilter, SearchHitDTO,
    SearchPageDTO,
)

INDEX = "missions-v2"  # v2: додано report + english-аналізатор

_MAPPING = {
    "properties": {
        "name": {"type": "text", "analyzer": "english", "fields": {"raw": {"type": "keyword"}}},
        "description": {"type": "text", "analyzer": "english"},
        "report": {"type": "text", "analyzer": "english"},
        "type": {"type": "keyword", "normalizer": "lower"},
        "status": {"type": "keyword", "normalizer": "lower"},
        "agency_id": {"type": "keyword", "normalizer": "lower"},
        "celestial_body_id": {"type": "keyword", "normalizer": "lower"},
        "launch_year": {"type": "integer"},
        # Екіпаж — щоб результати пошуку мали ті самі дані, що й SQL; astronaut_id можна фільтрувати
        "crew": {"properties": {"astronaut_id": {"type": "keyword"}, "role": {"type": "keyword", "index": False}}},
    }
}
# 6 шардів: запит до індексу виконується паралельно — по потоку на шард. З одним шардом (192 млн
# документів, 29 ГБ) ES обробляв запит в одному потоці з 10 ядер. Наявний індекс розділено так само
# (_split, docs/load_testing.md, «Вузькі місця»); реплік немає — вузол ES один
_SETTINGS = {"number_of_shards": 6, "number_of_replicas": 0,
             "analysis": {"normalizer": {"lower": {"type": "custom", "filter": ["lowercase"]}}}}

_HIGHLIGHT = {
    "pre_tags": ["<mark>"],
    "post_tags": ["</mark>"],
    "encoder": "html",  # екранує текст, тож UI може безпечно вставити фрагмент як HTML
    "fields": {
        "report": {"fragment_size": 150, "number_of_fragments": 2},
        "description": {"fragment_size": 150, "number_of_fragments": 1},
        "name": {"number_of_fragments": 0},
    },
}


class ElasticsearchMissionSearchAdapter(MissionSearchPort):
    def __init__(self, url: str = "http://localhost:9200", index: str = INDEX, client: Any = None):
        self._es = client or AsyncElasticsearch(url)
        self._index = index
        self._ready = False   # індекс із нашим маппінгом існує

    async def init_index(self) -> None:
        if not await self._es.indices.exists(index=self._index):
            await self._es.indices.create(index=self._index, mappings=_MAPPING, settings=_SETTINGS)
        else:
            # Індекс, створений до появи нових полів (напр. crew): додаємо їх до маппінгу. Нові поля
            # додаються без переіндексації; змінити тип наявного поля так не можна — ES поверне помилку
            await self._es.indices.put_mapping(index=self._index, properties=_MAPPING["properties"])
        self._ready = True

    async def _ensure_index(self) -> None:
        """Якщо на старті Elasticsearch не відповідав, індекс створюється перед першим записом: інакше
        Elasticsearch створив би його сам, без english-аналізатора."""
        if not self._ready:
            await self.init_index()

    @property
    def client(self) -> AsyncElasticsearch:
        """Спільний клієнт для інших індексів того самого кластера (астронавти)."""
        return self._es

    async def close(self) -> None:
        await self._es.close()

    async def index_many(self, missions: List[MissionDTO]) -> None:
        await self._ensure_index()
        actions = ({"_index": self._index, "_id": m.id,
                    "_source": m.model_dump(exclude={"id"})} for m in missions)
        # Без примусового refresh: документи з'являються в пошуку протягом ~1 с (refresh_interval),
        # що не гальмує генератор на тисячах док/с
        await async_bulk(self._es, actions)

    async def count(self) -> int:
        await self._ensure_index()
        return int((await self._es.count(index=self._index))["count"])

    async def count_filtered(self, flt: MissionFilter) -> Optional[int]:
        # Фільтри по keyword/integer ES тримає як закешовані бітові множини: точний count за тілом, типом,
        # статусом і роками на 190 млн документів — ~2 мс (перший раз ~1 с). Той самий count(*) у Citus — 17 с
        res = await self._es.count(index=self._index, query={"bool": {"filter": self._filters(flt)}})
        return int(res["count"])

    @staticmethod
    def _filters(flt: MissionFilter) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        for field, value in (("celestial_body_id", flt.body), ("type", flt.type), ("status", flt.status)):
            if value:
                out.append({"term": {field: value.lower()}})
        rng = {k: v for k, v in (("gte", flt.year_from), ("lte", flt.year_to)) if v is not None}
        if rng:
            out.append({"range": {"launch_year": rng}})
        return out

    @staticmethod
    def _to_dto(hit: Dict[str, Any]) -> MissionDTO:
        return MissionDTO(id=hit["_id"], **hit["_source"])

    async def get_by_id(self, mission_id: str) -> Optional[MissionDTO]:
        # 404 — звичайна відповідь «немає», а не збій ES: не має відкривати запобіжник
        resp = await self._es.options(ignore_status=404).get(index=self._index, id=mission_id)
        doc = getattr(resp, "body", resp)
        return self._to_dto(doc) if doc.get("found") else None

    # Скільки збігів рахувати точно. track_total_hits=True змушує ES перебрати всі збіги: на 190 млн
    # документів «moon landing» (140 млн збігів) — 4,8 с, з межею 10 000 — 0,12 с. Глибше 10 000
    # результатів ES однаково не гортає (index.max_result_window), тож для сторінок межа нічого не змінює
    TOTAL_HITS_CAP = 10_000

    async def search(self, text: str, flt: MissionFilter) -> SearchPageDTO:
        has_text = bool(text.strip())
        # operator=and — у документі мають бути всі слова запиту (як у пошуковиках). Релевантніше й удвічі
        # швидше: з «будь-яким словом» кожне слово синтетичного словника збігається з десятками мільйонів
        # документів. prefix_length=1 — опечатку в першій літері не шукаємо: менше варіантів для fuzziness
        must = ([{"multi_match": {"query": text, "fields": ["name^3", "report", "description"],
                                  "operator": "and", "fuzziness": "AUTO", "prefix_length": 1}}]
                if has_text else [{"match_all": {}}])
        kwargs: Dict[str, Any] = dict(
            index=self._index, from_=flt.offset, size=flt.limit, track_total_hits=self.TOTAL_HITS_CAP,
            query={"bool": {"must": must, "filter": self._filters(flt)}})
        if has_text:
            kwargs["highlight"] = _HIGHLIGHT
            # Рання зупинка: кожен шард перестає перебирати збіги, набравши TOTAL_HITS_CAP, і бере найкращі
            # з них. Запит зі словами, що є в мільйонах документів, — 30 мс замість 350 (і в 10 разів менше
            # CPU, а саме CPU обмежувало пошук під навантаженням). Для таких запитів топ обирається з перших
            # ~60 000 збігів, а не з усіх; кількість і так «понад 10 000». Вибіркові запити — повні й точні
            kwargs["terminate_after"] = self.TOTAL_HITS_CAP
        else:
            # Той самий порядок, що в SQL-списку (рік, далі назва) — резервний список з ES виглядає так само
            kwargs["sort"] = [{"launch_year": flt.order}, {"name.raw": "asc" if flt.order == "desc" else "desc"}]
        res = await self._es.search(**kwargs)
        hits = res["hits"]
        return SearchPageDTO(
            total=hits["total"]["value"], total_exact=hits["total"].get("relation", "eq") == "eq",
            items=[SearchHitDTO(mission=self._to_dto(h), highlights=h.get("highlight", {}))
                   for h in hits["hits"]])

    # Рекомендаціям досить найкращих серед перших кандидатів: без ранньої зупинки «те саме тіло» й
    # more_like_this збігалися з десятками мільйонів документів — 24,6 с, тайм-аут, і ці тайм-аути
    # відкривали спільний запобіжник ES, ламаючи й пошук. З зупинкою на 2 000 збігів на шард — ~0,4 с
    SIMILAR_TERMINATE_AFTER = 2_000

    async def find_similar(self, mission: MissionDTO, limit: int) -> List[MissionDTO]:
        res = await self._es.search(
            index=self._index, size=limit, track_total_hits=False,
            terminate_after=self.SIMILAR_TERMINATE_AFTER, query={
            "bool": {
                "should": [
                    {"more_like_this": {"fields": ["name", "report", "description"],
                                        "like": [{"_index": self._index, "_id": mission.id}],
                                        "min_term_freq": 1, "min_doc_freq": 1, "max_query_terms": 12}},
                    {"term": {"celestial_body_id": {"value": mission.celestial_body_id.lower(), "boost": 2}}},
                    {"term": {"type": {"value": mission.type.lower(), "boost": 1.5}}},
                    {"term": {"agency_id": {"value": mission.agency_id.lower(), "boost": 0.5}}},
                ],
                "minimum_should_match": 1,
                "must_not": [{"ids": {"values": [mission.id]}}],
            }})
        return [self._to_dto(h) for h in res["hits"]["hits"]]

    # ---------- Модифікації та видалення ----------
    async def update_status(self, ids: List[str], status: str) -> None:
        actions = ({"_op_type": "update", "_index": self._index, "_id": i, "doc": {"status": status}}
                   for i in ids)
        # Документ міг бути вже видалений — такі помилки (404) не зупиняють решту пачки
        await async_bulk(self._es, actions, raise_on_error=False)

    def _filter_query(self, flt: MissionFilter) -> Dict[str, Any]:
        return {"bool": {"filter": self._filters(flt)}}

    async def update_status_by_filter(self, flt: MissionFilter, status: str) -> None:
        await self._es.update_by_query(
            index=self._index, query=self._filter_query(flt), conflicts="proceed",
            wait_for_completion=False,
            script={"source": "ctx._source.status = params.s", "params": {"s": status}})

    async def delete_ids(self, ids: List[str], wait_visible: bool = False) -> None:
        actions = ({"_op_type": "delete", "_index": self._index, "_id": i} for i in ids)
        # wait_for: інакше пошук ще ~1 с бачить видалену місію, і перший такий запит знову кладе її в
        # щойно очищений кеш Redis на 5 хв
        await async_bulk(self._es, actions, raise_on_error=False, refresh="wait_for" if wait_visible else False)

    async def delete_by_filter(self, flt: MissionFilter) -> str:
        # Мільйони документів видаляються довго — запускаємо задачу у фоні й не тримаємо HTTP-запит
        res = await self._es.delete_by_query(
            index=self._index, query=self._filter_query(flt), conflicts="proceed",
            wait_for_completion=False, slices="auto")
        return f"Elasticsearch: видалення виконується у фоні (задача {res.get('task')})"

    async def clear(self) -> None:
        self._ready = False
        # Назва може бути псевдонімом (після _split: missions-v2 -> missions-v3), а ES не видаляє індекс за
        # псевдонімом — видаляємо справжні індекси, на які він вказує; новий створиться під тією ж назвою
        targets = [self._index]
        try:
            targets = list(await self._es.indices.get_alias(name=self._index)) or targets
        except Exception:
            pass                                  # псевдоніма немає — назва і є індексом
        await self._es.indices.delete(index=",".join(targets), ignore_unavailable=True)
        await self.init_index()


ASTRONAUT_INDEX = "astronauts-v1"
_ASTRONAUT_MAPPING = {
    "properties": {
        "name": {"type": "text"},                                   # українською — стандартний аналізатор
        "name_en": {"type": "text", "analyzer": "english"},
        "bio": {"type": "text", "analyzer": "english"},             # біографія: moon ≈ moons, walked ≈ walk
        "country": {"type": "keyword"},
        "agency_id": {"type": "keyword"},
        "birth_year": {"type": "integer"},
    }
}


class ElasticsearchAstronautSearchAdapter(AstronautSearchPort):
    """Повнотекстовий пошук по біографіях астронавтів (окремий індекс, той самий кластер ES)."""

    def __init__(self, es: AsyncElasticsearch, index: str = ASTRONAUT_INDEX):
        self._es = es
        self._index = index

    async def index_many(self, astronauts: List[AstronautDTO]) -> None:
        if not await self._es.indices.exists(index=self._index):
            await self._es.indices.create(index=self._index, mappings=_ASTRONAUT_MAPPING)
        actions = ({"_index": self._index, "_id": a.id, "_source": a.model_dump(exclude={"id", "links"})}
                   for a in astronauts)
        # refresh: довідник пишеться раз на старті, і пошук має бачити його одразу
        await async_bulk(self._es, actions, refresh="wait_for")

    async def search(self, text: str, limit: int) -> AstronautSearchResultDTO:
        res = await self._es.search(
            index=self._index, size=limit, track_total_hits=True,
            query={"multi_match": {"query": text, "fields": ["name^3", "name_en^3", "bio"], "fuzziness": "AUTO"}},
            highlight={"pre_tags": ["<mark>"], "post_tags": ["</mark>"], "encoder": "html",
                       "fields": {"bio": {"fragment_size": 200, "number_of_fragments": 2}}})
        hits = res["hits"]
        return AstronautSearchResultDTO(
            total=hits["total"]["value"],
            items=[AstronautHitDTO(astronaut=AstronautDTO(id=h["_id"], **h["_source"]),
                                   highlights=h.get("highlight", {})) for h in hits["hits"]])

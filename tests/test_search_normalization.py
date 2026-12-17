"""Ключ кешу пошуку = терми аналізатора english (як в Elasticsearch): словоформи, стоп-слова й
присвійне 's не дають різних ключів; різні для ES запити — різні ключі."""
from pathlib import Path

import pytest

from application.english_analyzer import analyze, porter_stem
from application.search_normalization import NO_TERMS, cache_key, normalize_text
from domain.mission_dtos import MissionFilter

REFERENCE = Path(__file__).parent / "data" / "english_analyzer_reference.tsv"


def test_stemmer_matches_elasticsearch_reference():
    """2000 слів з термами, які повернув ES 8.11 `_analyze` (analyzer: english); порожній терм — стоп-слово."""
    rows = [line.split("\t") for line in REFERENCE.read_text(encoding="utf-8").splitlines()]
    assert len(rows) == 2000
    mismatches = [(w, ref, analyze(w)) for w, ref in rows if analyze(w) != ([ref] if ref else [])]
    assert mismatches == []


@pytest.mark.parametrize("word, stem", [
    ("landing", "land"), ("landed", "land"), ("lands", "land"), ("rovers", "rover"), ("mars", "mar"),
    ("ponies", "poni"), ("caresses", "caress"), ("hopping", "hop"), ("hoping", "hope"), ("sky", "sky"),
    ("generalizations", "gener"), ("oscillators", "oscil"), ("relational", "relat"), ("is", "is"),
])
def test_porter_classic_examples(word, stem):
    assert porter_stem(word) == stem


def test_word_forms_share_one_key():
    f = MissionFilter()
    assert cache_key("landing rover", f) == cache_key("landed rovers", f)
    assert cache_key("Landing rovers on Mars!", f) == cache_key("mars rover landed", f)
    assert cache_key("the rover's landing", f) == cache_key("rover land", f)
    assert normalize_text("Landing rovers on Mars!") == "land mar rover"


def test_different_queries_keep_different_keys():
    f = MissionFilter()
    assert cache_key("rover", f) != cache_key("orbiter", f)
    assert cache_key("rover", f) != cache_key("rover rover", f)   # повтор терма змінює оцінку в ES
    # Українські словоформи аналізатор english не об'єднує — ES шукає їх по-різному
    assert cache_key("марсохід", f) != cache_key("марсоходи", f)
    # Пошук лише зі стоп-слів нічого не знаходить, а порожній запит повертає всі місії
    assert normalize_text("the") == normalize_text("!!!") == NO_TERMS
    assert cache_key("the", f) != cache_key("", f)


def test_service_serves_word_form_from_cache():
    import asyncio

    from adapters.outbound.in_memory_mission_repository import (
        InMemoryMissionSearch, InMemoryRecentQueries, InMemorySearchCache,
    )
    from application.mission_services import MissionSearchService

    svc = MissionSearchService(InMemoryMissionSearch(), InMemorySearchCache(), InMemoryRecentQueries())
    first = asyncio.run(svc.search("landing rover", MissionFilter()))
    second = asyncio.run(svc.search("landed rovers", MissionFilter()))
    assert (first.cache, second.cache) == ("MISS", "HIT")
    assert second.query == "landed rovers"


def test_sort_direction_is_part_of_cache_key_only_when_not_default():
    from application.search_normalization import cache_key
    from domain.mission_dtos import MissionFilter
    assert cache_key("", MissionFilter()) == cache_key("", MissionFilter(order="desc"))
    assert cache_key("", MissionFilter(order="asc")) != cache_key("", MissionFilter())

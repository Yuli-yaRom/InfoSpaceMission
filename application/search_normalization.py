"""Нормалізація пошукового запиту для ключа кешу Redis (п. 15).

Ключ будується з тих самих термів, за якими шукає Elasticsearch (application/english_analyzer.py):
регістр, пунктуація, порядок слів, словоформи (landing / landed / lands → land), присвійне 's
і стоп-слова (the, on, of…) на ключ не впливають. Тож «Landing rovers on Mars!» і «mars rover landed»
мають один ключ, а запити, які ES виконує по-різному, — різні ключі.
До термів додаються відсортовані фільтри й пагінація.
"""
import hashlib
from typing import Any, Dict

from application.english_analyzer import analyze
from domain.mission_dtos import MissionFilter

# Текст є, але термів після аналізу немає («the», «!!!»): ES шукає і нічого не знаходить,
# тоді як порожній запит повертає всі місії. Ключі мусять відрізнятися.
NO_TERMS = "<без термів>"


def normalize_text(text: str) -> str:
    terms = analyze(text)
    if not terms and text.strip():
        return NO_TERMS
    return " ".join(sorted(terms))


def active_filters(flt: MissionFilter) -> Dict[str, Any]:
    """Лише задані фільтри (без пагінації) — для показу в списку останніх запитів."""
    data = flt.model_dump(exclude={"limit", "offset"})
    if data.get("order") == "desc":
        data.pop("order")   # типовий напрям не показуємо й не додаємо в ключ кешу — старі ключі лишаються дійсними
    return {k: (v.lower() if isinstance(v, str) else v) for k, v in data.items() if v not in (None, "")}


def normalize_query(text: str, flt: MissionFilter) -> str:
    parts = [f"q={normalize_text(text)}"]
    parts += [f"{k}={v}" for k, v in sorted(active_filters(flt).items())]
    parts += [f"limit={flt.limit}", f"offset={flt.offset}"]
    return "|".join(parts)


def cache_key(text: str, flt: MissionFilter) -> str:
    digest = hashlib.sha1(normalize_query(text, flt).encode("utf-8")).hexdigest()
    return f"search:{digest}"

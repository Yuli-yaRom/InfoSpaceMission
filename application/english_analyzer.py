"""Локальна копія аналізатора english з Elasticsearch — для ключа кешу пошуку.

Elasticsearch шукає не за словами запиту, а за термами, які дає аналізатор english поля
(name, description, report — див. elasticsearch_adapter._MAPPING):
    standard tokenizer → english_possessive ('s) → lowercase → стоп-слова _english_ → porter_stem
Тож «landing rovers» і «landed rover» для нього один і той самий запит: [land, rover].
Ключ кешу будується з тих самих термів — однакові для ES запити дають один ключ,
різні — різні ключі (інакше кеш віддав би чужий результат).

Аналіз локальний, а не через ES `_analyze`: кеш має відповідати і тоді, коли Elasticsearch недоступний.
Відповідність перевірено на 7364 словах із Elasticsearch 8.11 (0 розбіжностей); 2000 з них з еталонними
термами ES — у tests/data/english_analyzer_reference.tsv (тест tests/test_search_normalization.py).

Український текст аналізатор english не стемить: «марсохід» і «марсоходи» — різні терми і для ES, і тут.
"""
import re
from typing import List

# Стоп-слова Elasticsearch _english_ (= EnglishAnalyzer.ENGLISH_STOP_WORDS_SET у Lucene)
ENGLISH_STOP_WORDS = frozenset("""
a an and are as at be but by for if in into is it no not of on or such
that the their then there these they this to was will with
""".split())

# Токен: слово, де частини з'єднані крапкою, комою, двокрапкою чи апострофом («mars's», «3.5», «м'яка»).
# Standard tokenizer розриває частину таких сполучень (напр. «a.5»); тут вони лишаються одним
# токеном. Розбіжність у цей бік дає лише зайвий промах кешу, а не хибний збіг ключів.
_TOKEN = re.compile(r"\w+(?:[.,:'’]\w+)*")
_POSSESSIVE = re.compile(r"['’]s$")


def analyze(text: str) -> List[str]:
    """Терми запиту в порядку появи (з повторами — повтор терма впливає на оцінку в ES)."""
    out = []
    for token in _TOKEN.findall(text.lower()):
        token = _POSSESSIVE.sub("", token)
        if token and token not in ENGLISH_STOP_WORDS:
            out.append(porter_stem(token))
    return out


# ---------- Стемер Портера (оригінальний алгоритм 1980 р., як PorterStemmer у Lucene) ----------
_STEP2 = (("ational", "ate"), ("tional", "tion"), ("enci", "ence"), ("anci", "ance"), ("izer", "ize"),
          ("bli", "ble"), ("alli", "al"), ("entli", "ent"), ("eli", "e"), ("ousli", "ous"),
          ("ization", "ize"), ("ation", "ate"), ("ator", "ate"), ("alism", "al"), ("iveness", "ive"),
          ("fulness", "ful"), ("ousness", "ous"), ("aliti", "al"), ("iviti", "ive"), ("biliti", "ble"),
          ("logi", "log"))
_STEP3 = (("icate", "ic"), ("ative", ""), ("alize", "al"), ("iciti", "ic"), ("ical", "ic"),
          ("ful", ""), ("ness", ""))
_STEP4 = ("al", "ance", "ence", "er", "ic", "able", "ible", "ant", "ement", "ment", "ent", "ion",
          "ou", "ism", "ate", "iti", "ous", "ive", "ize")


def _cons(w: str, i: int) -> bool:
    ch = w[i]
    if ch in "aeiou":
        return False
    if ch == "y":
        return i == 0 or not _cons(w, i - 1)
    return True


def _m(stem: str) -> int:
    """Кількість послідовностей «голосні→приголосні» (VC) в основі."""
    n, i, size = 0, 0, len(stem)
    while i < size and _cons(stem, i):
        i += 1
    while i < size:
        while i < size and not _cons(stem, i):
            i += 1
        if i >= size:
            break
        while i < size and _cons(stem, i):
            i += 1
        n += 1
    return n


def _vowel_in(stem: str) -> bool:
    return any(not _cons(stem, i) for i in range(len(stem)))


def _double_c(w: str) -> bool:
    return len(w) >= 2 and w[-1] == w[-2] and _cons(w, len(w) - 1)


def _cvc(w: str) -> bool:
    """Закінчується на приголосна-голосна-приголосна, і остання не w, x, y (hop, але не snow)."""
    i = len(w) - 1
    if i < 2 or not _cons(w, i) or _cons(w, i - 1) or not _cons(w, i - 2):
        return False
    return w[i] not in "wxy"


def _replace(w: str, rules, min_m: int) -> str:
    for suffix, repl in rules:
        if w.endswith(suffix):
            stem = w[: len(w) - len(suffix)]
            return stem + repl if _m(stem) > min_m else w
    return w


def porter_stem(w: str) -> str:
    if len(w) <= 2:
        return w
    # Крок 1a: множина
    if w.endswith("s"):
        if w.endswith("sses"):
            w = w[:-2]
        elif w.endswith("ies"):
            w = w[:-2]
        elif not w.endswith("ss"):
            w = w[:-1]
    # Крок 1b: -eed, -ed, -ing
    if w.endswith("eed"):
        if _m(w[:-3]) > 0:
            w = w[:-1]
    else:
        for suffix in ("ed", "ing"):
            if w.endswith(suffix) and _vowel_in(w[: -len(suffix)]):
                w = w[: -len(suffix)]
                if w.endswith(("at", "bl", "iz")):
                    w += "e"
                elif _double_c(w):
                    if w[-1] not in "lsz":
                        w = w[:-1]
                elif _m(w) == 1 and _cvc(w):
                    w += "e"
                break
    # Крок 1c: y → i після голосної в основі
    if w.endswith("y") and _vowel_in(w[:-1]):
        w = w[:-1] + "i"
    # Кроки 2–3: подвійні суфікси → прості
    w = _replace(w, _STEP2, 0)
    w = _replace(w, _STEP3, 0)
    # Крок 4: відкинути суфікс, якщо основа довга (m > 1)
    for suffix in _STEP4:
        if w.endswith(suffix):
            stem = w[: len(w) - len(suffix)]
            if _m(stem) > 1 and (suffix != "ion" or stem.endswith(("s", "t"))):
                w = stem
            break
    # Крок 5: кінцеве e і подвійне l
    if w.endswith("e"):
        stem = w[:-1]
        m = _m(stem)
        if m > 1 or (m == 1 and not _cvc(stem)):
            w = stem
    if w.endswith("ll") and _m(w) > 1:
        w = w[:-1]
    return w

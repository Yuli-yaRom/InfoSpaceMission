"""Посилання на трансляцію / відео запуску і 3D-модель апарату, на профіль астронавта.

Посилання будуються з даних місії (назва, тип, тіло), тож не потребують окремих колонок і є навіть
у згенерованих місій. Це посилання на пошук (YouTube, Sketchfab, Вікіпедія), а не на конкретний ролик
чи модель: пошукова сторінка не «ламається», якщо ролик видалять, і працює для будь-якої місії.
"""
import re
from typing import List
from urllib.parse import quote_plus

from domain.mission_dtos import AstronautDTO, LinkDTO, MissionDTO

_KIND = {"ROVER": "rover", "ORBITER": "orbiter", "LANDER": "lander", "CREWED": "crewed spacecraft",
         "PROBE": "space probe"}
# Назви згенерованих місій (adapters/outbound/fake_generator.py) — «Gen-123456»: шукати за такою назвою
# марно, тож для них шукаємо апарат того самого типу біля того самого тіла
_GENERATED = re.compile(r"^Gen-\d+$")


def mission_links(m: MissionDTO) -> List[LinkDTO]:
    kind = _KIND.get(m.type.upper(), "spacecraft")
    body = m.celestial_body_id.capitalize()
    if _GENERATED.match(m.name):
        video, model = f"{body} {kind} mission launch", f"{body} {kind}"
    else:
        video, model = f"{m.name} {m.agency_id} launch", f"{m.name} {kind}"
    return [
        LinkDTO(kind="broadcast", label="Трансляція / відео запуску (YouTube)",
                url="https://www.youtube.com/results?search_query=" + quote_plus(video)),
        LinkDTO(kind="model3d", label="3D-модель апарату (Sketchfab)",
                url="https://sketchfab.com/search?type=models&q=" + quote_plus(model)),
    ]


def astronaut_links(a: AstronautDTO) -> List[LinkDTO]:
    return [
        LinkDTO(kind="profile", label="Вікіпедія",
                url="https://en.wikipedia.org/w/index.php?search=" + quote_plus(f"{a.name_en} astronaut")),
        LinkDTO(kind="broadcast", label="Відео (YouTube)",
                url="https://www.youtube.com/results?search_query=" + quote_plus(f"{a.name_en} astronaut")),
    ]

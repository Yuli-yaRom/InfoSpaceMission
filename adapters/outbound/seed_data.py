"""Реальні місії й екіпажі пілотованих місій. Опис — українською, звіт (report) — англійською для
аналізатора english (стемінг).

Id кожної місії сталий (UUIDv5 від назви): на старті застосунок дописує місії, яких ще немає
(application/seed_service.py), — і в порожню БД, і в наповнену, без дублікатів.
"""
import uuid
from typing import Dict, List, Tuple

from domain.mission_dtos import CrewAssignmentDTO, MissionCreateRequest, MissionDTO

_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "infospacemission/seed")

_SEED = [
    ("Curiosity", "ROVER", "COMPLETED", "NASA", "mars", 2011, "Марсохід, що досліджує кратер Гейл", "The rover landed in Gale Crater in 2012 using a sky crane. It drilled rock samples and found evidence of an ancient lake. The rover is still driving up Mount Sharp."),
    ("Perseverance", "ROVER", "ACTIVE", "NASA", "mars", 2020, "Марсохід у кратері Єзеро, збирає зразки ґрунту", "The rover landed in Jezero Crater and is collecting rock samples for a future return mission. It carried the Ingenuity helicopter, which made the first powered flight on another planet."),
    ("Opportunity", "ROVER", "COMPLETED", "NASA", "mars", 2003, "Марсохід, що пропрацював майже 15 років", "The rover landed at Meridiani Planum and found hematite that formed in water. It was planned for 90 days but kept driving for almost 15 years until a dust storm ended the mission."),
    ("Zhurong", "ROVER", "COMPLETED", "CNSA", "mars", 2020, "Перший китайський марсохід", "The rover landed on Utopia Planitia together with the Tianwen-1 orbiter. Its radar studied layers of buried sediment before the rover went into hibernation."),
    ("Mars Express", "ORBITER", "ACTIVE", "ESA", "mars", 2003, "Орбітальний апарат ЄКА для картографування Марса", "The orbiter has been mapping the surface and atmosphere since 2003. Its radar detected signs of liquid water beneath the south polar ice."),
    ("Mars Polar Lander", "LANDER", "FAILED", "NASA", "mars", 1999, "Посадковий апарат, втрачений під час посадки", "The lander was lost during descent near the south pole. Investigators concluded the engines probably shut down early after a false touchdown signal."),
    ("Apollo 11", "CREWED", "COMPLETED", "NASA", "moon", 1969, "Перша пілотована висадка людини на Місяць", "Astronauts landed on the Moon in the Sea of Tranquility and walked on the surface. The crew collected lunar samples and returned safely to Earth."),
    ("Chandrayaan-3", "LANDER", "COMPLETED", "ISRO", "moon", 2023, "Посадка поблизу південного полюса Місяця", "The lander touched down near the lunar south pole and deployed a small rover. The rover measured sulphur and other elements in the soil."),
    ("Luna 9", "LANDER", "COMPLETED", "Roscosmos", "moon", 1966, "Перша м'яка посадка на Місяць", "The probe made the first soft landing on the Moon and transmitted panoramic images of the surface, showing that the ground could support a landing craft."),
    ("Artemis III", "CREWED", "PLANNED", "NASA", "moon", 2027, "Пілотована місія висадки на Місяць", "The planned mission will land astronauts near the lunar south pole. The crew will sample ice deposits in permanently shadowed craters."),
    ("Vostok 1", "CREWED", "COMPLETED", "Roscosmos", "earth", 1961, "Перший політ людини в космос", "Yuri Gagarin completed one orbit of Earth in 108 minutes. After reentry he ejected from the capsule and landed by parachute."),
    ("Vostok 6", "CREWED", "COMPLETED", "Roscosmos", "earth", 1963, "Перший політ жінки в космос", "Valentina Tereshkova orbited Earth 48 times in almost three days and took photographs of the horizon used to study aerosol layers in the atmosphere."),
    ("Shenzhou 5", "CREWED", "COMPLETED", "CNSA", "earth", 2003, "Перший пілотований політ Китаю", "Yang Liwei orbited Earth 14 times in about 21 hours before the capsule landed in Inner Mongolia."),
    ("Apollo 8", "CREWED", "COMPLETED", "NASA", "moon", 1968, "Перший пілотований обліт Місяця", "The crew orbited the Moon ten times on Christmas Eve 1968 and photographed Earthrise above the lunar horizon."),
    ("Apollo 13", "CREWED", "FAILED", "NASA", "moon", 1970, "Висадку скасовано після вибуху кисневого бака; екіпаж повернувся живим", "An oxygen tank exploded on the way to the Moon. The landing was aborted and the crew used the lunar module as a lifeboat to return safely to Earth."),
    ("Apollo 17", "CREWED", "COMPLETED", "NASA", "moon", 1972, "Остання висадка людей на Місяць", "Astronauts explored the Taurus-Littrow valley with the lunar rover for three days and collected 110 kg of rock and soil samples, including orange volcanic glass."),
    ("Voyager 2", "PROBE", "ACTIVE", "NASA", "neptune", 1977, "Зонд, що пролетів повз Уран і Нептун", "The probe flew past Jupiter, Saturn, Uranus and Neptune. It is the only spacecraft that has visited the ice giants and it is still sending data from interstellar space."),
]


_CMD, _CMP, _LMP = "командир", "пілот командного модуля", "пілот місячного модуля"
# Місія -> [(астронавт, роль)]; id астронавтів — з reference_data.ASTRONAUTS
_CREWS: Dict[str, List[Tuple[str, str]]] = {
    "Vostok 1": [("yuri-gagarin", "пілот")],
    "Vostok 6": [("valentina-tereshkova", "пілот")],
    "Shenzhou 5": [("yang-liwei", "пілот")],
    "Apollo 8": [("frank-borman", _CMD), ("jim-lovell", _CMP), ("william-anders", _LMP)],
    "Apollo 11": [("neil-armstrong", _CMD), ("michael-collins", _CMP), ("buzz-aldrin", _LMP)],
    "Apollo 13": [("jim-lovell", _CMD), ("jack-swigert", _CMP), ("fred-haise", _LMP)],
    "Apollo 17": [("gene-cernan", _CMD), ("ronald-evans", _CMP), ("harrison-schmitt", _LMP)],
}


def seed_id(name: str) -> str:
    return str(uuid.uuid5(_NAMESPACE, name))


def seed_requests() -> List[MissionCreateRequest]:
    return [MissionCreateRequest(name=n, type=t, status=s, agency_id=a, celestial_body_id=b,
                                 launch_year=y, description=d, report=r,
                                 crew=[CrewAssignmentDTO(astronaut_id=i, role=role) for i, role in _CREWS.get(n, [])])
            for n, t, s, a, b, y, d, r in _SEED]


def seed_missions() -> List[MissionDTO]:
    return [MissionDTO(id=seed_id(r.name), **r.model_dump()) for r in seed_requests()]

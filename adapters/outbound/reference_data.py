"""Довідники агентств, небесних тіл і астронавтів. Під час старту записуються в БД; щоб додати запис,
допишіть рядок тут. Біографії астронавтів — англійською, для аналізатора english в Elasticsearch."""
from domain.mission_dtos import AgencyDTO, AstronautDTO, CelestialBodyDTO, CrewMemberDTO, MissionDetailsDTO, MissionDTO

AGENCIES = [AgencyDTO(id=i, name=n, country=c) for i, n, c in (
    ("NASA", "Національне управління з аеронавтики і дослідження космічного простору", "США"),
    ("ESA", "Європейське космічне агентство", "країни Європи"),
    ("ISRO", "Індійська організація космічних досліджень", "Індія"),
    ("CNSA", "Китайське національне космічне управління", "Китай"),
    ("Roscosmos", "Роскосмос", "Росія"),
)]

BODIES = [CelestialBodyDTO(id=i, name=n, kind=k) for i, n, k in (
    ("mars", "Марс", "планета"),
    ("moon", "Місяць", "супутник Землі"),
    ("venus", "Венера", "планета"),
    ("neptune", "Нептун", "планета"),
    ("earth", "Земля", "планета (навколоземна орбіта)"),
)]

ASTRONAUTS = [AstronautDTO(id=i, name=n, name_en=e, country=c, agency_id=a, birth_year=y, bio=b)
              for i, n, e, c, a, y, b in (
    ("neil-armstrong", "Ніл Армстронг", "Neil Armstrong", "США", "NASA", 1930,
     "American naval aviator, test pilot of the X-15 rocket plane and aeronautical engineer. He commanded "
     "Gemini 8, performing the first docking of two spacecraft in orbit, and Apollo 11, becoming the first "
     "person to walk on the Moon on 20 July 1969."),
    ("buzz-aldrin", "Базз Олдрін", "Buzz Aldrin", "США", "NASA", 1930,
     "Fighter pilot with a doctorate in astronautics from MIT, where he studied orbital rendezvous. On Gemini 12 "
     "he showed that astronauts can work outside the spacecraft. As lunar module pilot of Apollo 11 he was the "
     "second person to walk on the Moon."),
    ("michael-collins", "Майкл Коллінз", "Michael Collins", "США", "NASA", 1930,
     "Test pilot who flew Gemini 10 and made two spacewalks. As command module pilot of Apollo 11 he orbited the "
     "Moon alone in Columbia while his crewmates landed. He later directed the National Air and Space Museum."),
    ("frank-borman", "Френк Борман", "Frank Borman", "США", "NASA", 1928,
     "Air Force test pilot who commanded the fourteen-day Gemini 7 endurance flight and Apollo 8, the first "
     "crewed mission to orbit the Moon, in December 1968."),
    ("jim-lovell", "Джим Ловелл", "Jim Lovell", "США", "NASA", 1928,
     "Naval aviator who flew Gemini 7, Gemini 12 and Apollo 8, the first flight around the Moon. He commanded "
     "Apollo 13: after an oxygen tank exploded the landing was aborted and the crew returned safely to Earth."),
    ("william-anders", "Вільям Андерс", "William Anders", "США", "NASA", 1933,
     "Air Force pilot and nuclear engineer. As lunar module pilot of Apollo 8 he photographed Earthrise, the "
     "Earth rising above the lunar horizon."),
    ("jack-swigert", "Джек Свайгерт", "Jack Swigert", "США", "NASA", 1931,
     "Test pilot who joined the Apollo 13 crew as command module pilot three days before launch and helped "
     "bring the damaged spacecraft home."),
    ("fred-haise", "Фред Гейз", "Fred Haise", "США", "NASA", 1933,
     "Test pilot and lunar module pilot of Apollo 13. The lunar module Aquarius served as a lifeboat for the "
     "crew after the explosion. He later flew the Space Shuttle Enterprise approach and landing tests."),
    ("gene-cernan", "Юджин Сернан", "Gene Cernan", "США", "NASA", 1934,
     "Naval aviator who flew Gemini 9A and Apollo 10. He commanded Apollo 17 and was the last person to walk on "
     "the Moon, in December 1972."),
    ("ronald-evans", "Рональд Еванс", "Ronald Evans", "США", "NASA", 1933,
     "Naval aviator and command module pilot of Apollo 17. He stayed in lunar orbit mapping the surface and "
     "made a spacewalk on the way back to Earth to retrieve film cassettes."),
    ("harrison-schmitt", "Гаррісон Шмітт", "Harrison Schmitt", "США", "NASA", 1935,
     "Geologist and lunar module pilot of Apollo 17, the only professional scientist to walk on the Moon. He "
     "explored the Taurus-Littrow valley and collected rock samples, including orange volcanic soil."),
    ("yuri-gagarin", "Юрій Гагарін", "Yuri Gagarin", "СРСР", "Roscosmos", 1934,
     "Soviet pilot and the first human in space: on 12 April 1961 Vostok 1 carried him once around Earth in "
     "108 minutes."),
    ("valentina-tereshkova", "Валентина Терешкова", "Valentina Tereshkova", "СРСР", "Roscosmos", 1937,
     "Textile worker and amateur parachutist selected as a cosmonaut. In June 1963 she flew Vostok 6 and became "
     "the first woman in space, orbiting Earth 48 times."),
    ("yang-liwei", "Ян Лівей", "Yang Liwei", "Китай", "CNSA", 1965,
     "Military pilot and the first astronaut of China. In October 2003 Shenzhou 5 carried him around Earth "
     "14 times, making China the third country to launch a human into space."),
)]


def details_from_reference(m: MissionDTO) -> MissionDetailsDTO:
    """Картка місії без БД (шард із нею недоступний): документ з Elasticsearch + ці самі довідники.
    Довідники незмінні під час роботи, тож результат той самий, що дав би JOIN у Citus."""
    agencies = {a.id.lower(): a for a in AGENCIES}
    bodies = {b.id.lower(): b for b in BODIES}
    astronauts = {a.id: a for a in ASTRONAUTS}
    return MissionDetailsDTO(
        **m.model_dump(), source="index",
        agency=agencies.get(m.agency_id.lower()),
        celestial_body=bodies.get(m.celestial_body_id.lower()),
        crew_members=[CrewMemberDTO(astronaut=astronauts[c.astronaut_id], role=c.role)
                      for c in m.crew if c.astronaut_id in astronauts])

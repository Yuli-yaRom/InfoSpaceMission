"""ORM-моделі (SQLAlchemy): клас — таблиця, атрибут — колонка, об'єкт — рядок. Опис: docs/orm.md.

missions        — основна таблиця, у Citus розподілена за id;
agencies        — довідник агентств   }  маленькі звичайні таблиці
celestial_bodies — довідник тіл       }  (у Citus лежать на координаторі).

Зв'язки «багато місій — одне агентство / тіло» описано на рівні ORM, без FOREIGN KEY у БД: Citus не дозволяє
зовнішній ключ із розподіленої таблиці на звичайну, а перевірка ключа сповільнила б масовий запис.
Тому місія може мати агентство, якого немає в довіднику, — тоді mission.agency дорівнює None.

astronauts      — довідник астронавтів; у Citus — reference table (копія на кожному вузлі)
mission_crew    — зв'язок «багато-до-багатьох» місія ↔ астронавт (з роллю). У Citus розподілена
                  за mission_id і колокована з missions: екіпаж лежить у тому самому шарді, що й місія.
Для екіпажу зовнішні ключі в БД є (їх додає citus_cluster.setup_citus після розподілу таблиць):
mission_crew.mission_id → missions.id (ON DELETE CASCADE) і mission_crew.astronaut_id → astronauts.id.
Обидва перевіряються локально на воркері: місія — у колокованому шарді, астронавт — у копії reference table.
"""
from datetime import datetime
from typing import List, Optional

from sqlalchemy import DateTime, Index, Integer, SmallInteger, String, Text, func, text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from domain.mission_dtos import (
    AgencyDTO, AstronautDTO, CelestialBodyDTO, CrewAssignmentDTO, CrewMemberDTO, MissionDetailsDTO, MissionDTO,
)


class Base(DeclarativeBase):
    pass


class AgencyRow(Base):
    __tablename__ = "agencies"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)   # те саме значення, що missions.agency_id
    name: Mapped[str] = mapped_column(String(255))
    country: Mapped[str] = mapped_column(String(64))

    def to_dto(self) -> AgencyDTO:
        return AgencyDTO(id=self.id, name=self.name, country=self.country)


class CelestialBodyRow(Base):
    __tablename__ = "celestial_bodies"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)   # те саме, що missions.celestial_body_id
    name: Mapped[str] = mapped_column(String(64))
    kind: Mapped[str] = mapped_column(String(64))

    def to_dto(self) -> CelestialBodyDTO:
        return CelestialBodyDTO(id=self.id, name=self.name, kind=self.kind)


class AstronautRow(Base):
    __tablename__ = "astronauts"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(255))
    name_en: Mapped[str] = mapped_column(String(255))
    country: Mapped[str] = mapped_column(String(64))
    agency_id: Mapped[str] = mapped_column(String(64))
    birth_year: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    bio: Mapped[str] = mapped_column(Text, default="")

    def to_dto(self) -> AstronautDTO:
        return AstronautDTO(id=self.id, name=self.name, name_en=self.name_en, country=self.country,
                            agency_id=self.agency_id, birth_year=self.birth_year, bio=self.bio or "")


class CrewRow(Base):
    __tablename__ = "mission_crew"
    __table_args__ = (
        # Індекс зовнішнього ключа astronaut_id для запиту «місії астронавта»: у кожному шарді — пошук за
        # індексом і вже відсортовані за роком рядки, тож LIMIT читає лише першу сторінку, а не всі місії.
        # launch_year скопійовано з місії: він не змінюється, а без нього довелося б сортувати JOIN
        Index("ix_mission_crew_astronaut", "astronaut_id", "launch_year", "mission_id"),
    )

    # PRIMARY KEY починається з колонки розподілу (вимога Citus) і водночас є індексом ключа mission_id
    mission_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    astronaut_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    role: Mapped[str] = mapped_column(String(64))
    position: Mapped[int] = mapped_column(SmallInteger, default=0)   # порядок у складі (командир — 0)
    launch_year: Mapped[int] = mapped_column(Integer)

    astronaut: Mapped[Optional[AstronautRow]] = relationship(
        primaryjoin="foreign(CrewRow.astronaut_id) == AstronautRow.id", viewonly=True, lazy="raise")

    @classmethod
    def for_mission(cls, m: MissionDTO) -> List["CrewRow"]:
        return [cls(mission_id=m.id, astronaut_id=c.astronaut_id, role=c.role, position=i,
                    launch_year=m.launch_year) for i, c in enumerate(m.crew)]


class MissionRow(Base):
    __tablename__ = "missions"
    # Порядок сторінок списку місій (ORDER BY launch_year DESC, name, id). На наявній великій таблиці
    # будується у фоні: SqlMissionRepository.ensure_background_indexes
    __table_args__ = (Index("ix_missions_year_name_id", text("launch_year DESC"), "name", "id"),)

    # Колонка розподілу Citus (входить у PRIMARY KEY, як того вимагає Citus)
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    name: Mapped[str] = mapped_column(String(255))
    type: Mapped[str] = mapped_column(String(32), index=True)
    status: Mapped[str] = mapped_column(String(32), index=True)
    agency_id: Mapped[str] = mapped_column(String(64), index=True)
    celestial_body_id: Mapped[str] = mapped_column(String(64), index=True)
    launch_year: Mapped[int] = mapped_column(Integer, index=True)
    description: Mapped[str] = mapped_column(Text, default="")
    report: Mapped[str] = mapped_column(Text, default="")
    # Час вставки (годинник БД). Map-reduce рахує лише рядки до моменту зрізу, щоб
    # пряме читання воркерів і перевірка через координатор бачили однакові дані
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    # foreign() показує ORM, яка сторона посилається, бо FOREIGN KEY у БД немає.
    # viewonly — зв'язок лише для читання; lazy="raise" — довідники завантажуються тільки явно (selectinload),
    # а не окремим прихованим запитом на кожну місію (проблема N+1)
    agency: Mapped[Optional[AgencyRow]] = relationship(
        primaryjoin="foreign(MissionRow.agency_id) == AgencyRow.id", viewonly=True, lazy="raise")
    celestial_body: Mapped[Optional[CelestialBodyRow]] = relationship(
        primaryjoin="foreign(MissionRow.celestial_body_id) == CelestialBodyRow.id", viewonly=True, lazy="raise")
    # Екіпаж (mission_crew). Завантажується лише явно: selectinload(MissionRow.crew)
    crew: Mapped[List[CrewRow]] = relationship(
        primaryjoin="foreign(CrewRow.mission_id) == MissionRow.id", viewonly=True, lazy="raise",
        order_by=CrewRow.position)

    @classmethod
    def from_dto(cls, m: MissionDTO) -> "MissionRow":
        return cls(**m.model_dump(exclude={"crew"}))

    def to_dto(self) -> MissionDTO:
        return MissionDTO(id=self.id, name=self.name, type=self.type, status=self.status,
                          agency_id=self.agency_id, celestial_body_id=self.celestial_body_id,
                          launch_year=self.launch_year, description=self.description or "",
                          report=self.report or "",
                          crew=[CrewAssignmentDTO(astronaut_id=c.astronaut_id, role=c.role) for c in self.crew])

    def to_details(self) -> MissionDetailsDTO:
        """Разом зі зв'язаними об'єктами; вони мають бути завантажені через selectinload."""
        return MissionDetailsDTO(**self.to_dto().model_dump(),
                                 agency=self.agency.to_dto() if self.agency else None,
                                 celestial_body=self.celestial_body.to_dto() if self.celestial_body else None,
                                 crew_members=[CrewMemberDTO(astronaut=c.astronaut.to_dto(), role=c.role)
                                               for c in self.crew if c.astronaut is not None])

"""Фонове читання в окремому процесі ОС (демон-процес поруч із застосунком).

Застосунок (батьківський процес) запускає `python -m adapters.outbound.reader_process` і спілкується з ним
рядками JSON: у stdin — налаштування з повзунка, зі stdout — статус двічі на секунду. У дочірнього процесу —
свій цикл подій і свої з'єднання з БД, тож фонове читання займає окреме ядро процесора і не гальмує запис
генератора та відповіді API (в одному процесі Python усе це ділило б один цикл подій). Якщо процес упаде,
застосунок перезапустить його з тими самими налаштуваннями.
"""
import asyncio
import json
import logging
import os
import sys
import time
from typing import Optional

from application.mission_ports import ShadowReadUseCase
from domain.mission_dtos import ShadowReadSettingsDTO, ShadowReadSettingsPatch, ShadowReadStatusDTO

log = logging.getLogger(__name__)

STATUS_EVERY = 0.5


def _empty_status(settings: ShadowReadSettingsDTO) -> ShadowReadStatusDTO:
    return ShadowReadStatusDTO(settings=settings, in_flight=0, completed=0, errors=0, skipped=0, repeats=0,
                               repeat_pct=0.0, reads_per_second=0.0)


class ShadowReaderProcess(ShadowReadUseCase):
    """Батьківська сторона: тримає налаштування, запускає й наглядає за дочірнім процесом."""

    RESTART_DELAY = 2.0

    def __init__(self, database_url: str, settings: Optional[ShadowReadSettingsDTO] = None):
        self._url = database_url
        self._s = settings or ShadowReadSettingsDTO()
        self._status = _empty_status(self._s)
        self._proc: Optional[asyncio.subprocess.Process] = None
        self.restarts = 0

    # ---------- ShadowReadUseCase ----------
    def settings(self) -> ShadowReadSettingsDTO:
        return self._s

    def update(self, patch: ShadowReadSettingsPatch) -> ShadowReadStatusDTO:
        self._s = self._s.model_copy(update=patch.model_dump(exclude_none=True))
        self._send()
        log.info("Фонове читання: %d читань/с, до %d одночасно, повторів до %.0f %%",
                 self._s.reads_per_second, self._s.max_in_flight, self._s.repeat_ratio * 100)
        return self.status()

    def status(self) -> ShadowReadStatusDTO:
        return self._status.model_copy(update={"settings": self._s})

    def _send(self) -> None:
        if self._proc is not None and self._proc.stdin is not None and self._proc.returncode is None:
            self._proc.stdin.write((self._s.model_dump_json() + "\n").encode())

    # ---------- Нагляд за процесом ----------
    async def run(self) -> None:
        try:
            while True:
                await self._run_once()
                self.restarts += 1
                log.warning("Процес фонового читання завершився (код %s) — перезапуск за %.0f с",
                            self._proc.returncode if self._proc else None, self.RESTART_DELAY)
                self._status = _empty_status(self._s)
                await asyncio.sleep(self.RESTART_DELAY)
        finally:
            await self._stop()

    async def _run_once(self) -> None:
        env = dict(os.environ, DATABASE_URL=self._url)
        self._proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "adapters.outbound.reader_process",
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, env=env,
            limit=1 << 20)
        log.info("Процес фонового читання запущено (pid %d)", self._proc.pid)
        self._send()
        while True:
            line = await self._proc.stdout.readline()
            if not line:
                break
            try:
                self._status = ShadowReadStatusDTO.model_validate_json(line)
            except ValueError:
                log.debug("Процес читання: не JSON: %r", line[:200])
        await self._proc.wait()

    async def _stop(self) -> None:
        p = self._proc
        if p is None or p.returncode is not None:
            return
        try:
            p.stdin.close()            # дочірній процес бачить кінець stdin і завершується сам
            await asyncio.wait_for(p.wait(), timeout=5)
        except (asyncio.TimeoutError, ProcessLookupError, BrokenPipeError):
            p.kill()


# ---------- Дочірня сторона ----------
async def _child_main() -> None:
    from adapters.outbound.sql_mission_repository import SqlAstronautRepository, SqlMissionRepository
    from application.shadow_reader import ShadowReader

    from sqlalchemy.ext.asyncio import create_async_engine

    from adapters.outbound.sql_mission_repository import CITUS_SESSION_SETTINGS

    url = os.environ["DATABASE_URL"]
    # До 32 з'єднань — стільки, скільки одночасних читань за замовчуванням (max_in_flight); більше
    # одночасних чекають на з'єднання. Ліміт координатора — 100 з'єднань, застосунок займає ~40
    engine = (create_async_engine(url, pool_pre_ping=True, pool_size=16, max_overflow=16,
                                  connect_args={"server_settings": CITUS_SESSION_SETTINGS})
              if url.startswith("postgresql") else None)
    repo = SqlMissionRepository(url, engine=engine)
    reader = ShadowReader(repo, SqlAstronautRepository(repo.engine))
    loop = asyncio.get_running_loop()
    stdin = asyncio.StreamReader()
    await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(stdin), sys.stdin)
    out = sys.stdout

    async def settings_from_parent() -> None:
        while True:
            line = await stdin.readline()
            if not line:   # батьківський процес закрив канал або завершився — завершуємось і ми
                return
            reader.update(ShadowReadSettingsPatch.model_validate_json(line))

    async def report() -> None:
        while True:
            out.write(reader.status().model_dump_json() + "\n")
            out.flush()
            await asyncio.sleep(STATUS_EVERY)

    tasks = [asyncio.create_task(reader.run()), asyncio.create_task(report())]
    try:
        await settings_from_parent()
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await repo.close()


def _child_logging() -> None:
    """Ті самі рівні, що в застосунку (config/logging.yaml, LOG_LEVEL), але свій файл logs/reader.log:
    два процеси, що ротують один файл, заважали б один одному. stdout зайнятий статусом — консоль у stderr."""
    from logging.handlers import RotatingFileHandler

    from logging_setup import configure_logging

    configure_logging()
    root = logging.getLogger()
    for h in list(root.handlers):
        if isinstance(h, RotatingFileHandler) or getattr(h, "stream", None) is sys.stdout:
            root.removeHandler(h)
            h.close()
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s reader %(name)s: %(message)s")
    for h in (logging.StreamHandler(sys.stderr),
              RotatingFileHandler("logs/reader.log", maxBytes=10 << 20, backupCount=3, encoding="utf-8")):
        h.setFormatter(fmt)
        root.addHandler(h)


if __name__ == "__main__":
    _child_logging()
    started = time.monotonic()
    try:
        asyncio.run(_child_main())
    finally:
        logging.getLogger(__name__).info("Процес фонового читання завершено (працював %.0f с)",
                                         time.monotonic() - started)

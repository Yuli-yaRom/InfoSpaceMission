"""Стан, який має пережити падіння застосунку (тека SPOOL_DIR, у Docker — окремий том).

Файли скидаються в ОС після кожного запису (flush), але без fsync: дані переживають падіння процесу
й контейнера; при раптовому вимкненні живлення останні секунди можуть загубитися.
"""
import hashlib
import logging
import os
import re
import time
from pathlib import Path
from typing import List, Tuple

from application.mission_ports import BufferJournalPort, OverflowSpillPort, SearchBacklogPort
from domain.mission_dtos import MissionDTO

log = logging.getLogger(__name__)


def _try_mkdir(d: Path) -> None:
    """Тека недоступна (немає прав, диск, файл замість теки) — застосунок не падає: запис у неї
    кидатиме OSError, і власник файлу (генератор, доіндексація) працює далі в пам'яті з попередженням."""
    try:
        d.mkdir(parents=True, exist_ok=True)
    except OSError as e:
        log.warning("Тека %s недоступна (%s) — стан у ній не зберігатиметься, доки її не виправлять", d, e)


class FileBufferJournal(BufferJournalPort):
    """Одна пачка буфера — один файл JSONL. Пачку записано в БД — файл видаляється."""

    def __init__(self, directory: str):
        self._dir = Path(directory)
        _try_mkdir(self._dir)
        try:
            self._next = max((int(p.stem) for p in self._files()), default=0) + 1
        except OSError:
            self._next = 1

    def _files(self) -> List[Path]:
        return sorted(p for p in self._dir.glob("*.jsonl") if p.stem.isdigit())

    def new_key(self) -> str:
        key = f"{self._next:012d}"
        self._next += 1
        return key

    def append(self, key: str, rows: List[MissionDTO]) -> None:
        if not self._dir.is_dir():   # теку прибрали або її не вдалося створити на старті — ще раз
            self._dir.mkdir(parents=True, exist_ok=True)
        with open(self._dir / f"{key}.jsonl", "a", encoding="utf-8") as f:
            f.write("".join(m.model_dump_json() + "\n" for m in rows))

    def remove(self, key: str) -> None:
        (self._dir / f"{key}.jsonl").unlink(missing_ok=True)

    def load(self) -> List[Tuple[str, List[MissionDTO]]]:
        out = []
        for path in self._files():
            rows = []
            for line in path.read_bytes().splitlines():
                try:
                    rows.append(MissionDTO.model_validate_json(line))
                except ValueError:   # застосунок упав посеред запису рядка
                    log.warning("Буфер %s: обірваний рядок пропущено", path.name)
            if rows:
                out.append((path.stem, rows))
            else:
                path.unlink()
        return out


class FileOverflowSpill(OverflowSpillPort):
    """Черги вузлів, вивантажені з пам'яті на диск: <тека>/<вузол>/<ключ>.jsonl.

    Після вивантаження файл — ЄДИНА копія цих рядків (копії пачок у буфері видаляються), тож він пишеться
    у тимчасовий файл, скидається на диск (fsync) і лише тоді атомарно перейменовується: файл або є
    повністю, або його немає."""

    def __init__(self, directory: str):
        self._dir = Path(directory)
        _try_mkdir(self._dir)

    def _node_dir(self, node: str) -> Path:
        # Ім'я вузла (host:port) — не завжди допустиме ім'я теки; справжнє ім'я — у файлі node.txt
        safe = re.sub(r"[^A-Za-z0-9._-]", "_", node)[:60] + "-" + hashlib.sha1(node.encode()).hexdigest()[:8]
        d = self._dir / safe
        if not d.exists():
            d.mkdir(parents=True)
            (d / "node.txt").write_text(node, encoding="utf-8")
        return d

    def save(self, node: str, rows: List[MissionDTO]) -> str:
        d = self._node_dir(node)
        key = f"{time.time_ns():020d}"
        tmp = d / f"{key}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write("".join(m.model_dump_json() + "\n" for m in rows))
            f.flush()
            os.fsync(f.fileno())
        tmp.replace(d / f"{key}.jsonl")
        return key

    def list(self) -> List[Tuple[str, str, int]]:
        out = []
        if not self._dir.is_dir():
            return out
        for d in sorted(p for p in self._dir.iterdir() if p.is_dir()):
            name_file = d / "node.txt"
            if not name_file.exists():
                continue
            node = name_file.read_text(encoding="utf-8").strip()
            for tmp in d.glob("*.tmp"):     # вивантаження обірвалось до перейменування — рядки ще в буфері
                tmp.unlink(missing_ok=True)
            for p in sorted(d.glob("*.jsonl")):
                with open(p, "rb") as f:
                    out.append((node, p.stem, sum(1 for line in f if line.strip())))
        return sorted(out, key=lambda x: x[1])

    def load(self, node: str, key: str) -> List[MissionDTO]:
        rows = []
        for line in (self._node_dir(node) / f"{key}.jsonl").read_bytes().splitlines():
            if line.strip():
                rows.append(MissionDTO.model_validate_json(line))
        return rows

    def remove(self, node: str, key: str) -> None:
        (self._node_dir(node) / f"{key}.jsonl").unlink(missing_ok=True)


class FileSearchBacklog(SearchBacklogPort):
    def __init__(self, path: str):
        self._path = Path(path)
        _try_mkdir(self._path.parent)

    def load(self) -> Tuple[List[str], bool]:
        try:
            if not self._path.exists():
                return [], False
            lines = self._path.read_text(encoding="utf-8").split()
        except OSError as e:
            log.warning("Черга доіндексації %s не читається (%s) — починаємо з порожньої", self._path, e)
            return [], False
        return [x for x in lines if x != "*"], "*" in lines

    def add(self, ids: List[str]) -> None:
        with open(self._path, "a", encoding="utf-8") as f:
            f.write("".join(i + "\n" for i in ids))

    def replace(self, ids: List[str], full: bool) -> None:
        tmp = self._path.with_suffix(".tmp")
        tmp.write_text("".join(i + "\n" for i in (["*"] if full else []) + ids), encoding="utf-8")
        tmp.replace(self._path)


class InMemorySearchBacklog(SearchBacklogPort):
    """Без Docker і в тестах: черга живе лише в SearchSync."""

    def load(self) -> Tuple[List[str], bool]:
        return [], False

    def add(self, ids: List[str]) -> None: ...

    def replace(self, ids: List[str], full: bool) -> None: ...

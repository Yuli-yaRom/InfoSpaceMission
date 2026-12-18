"""Налаштування логів із конфігураційного файлу (config/logging.yaml; опис рівнів — у самому файлі)."""
import logging
import logging.config
import logging.handlers
import os
import sys
from pathlib import Path
from datetime import datetime, timezone
from typing import List, Optional

import yaml

DEFAULT_CONFIG = Path(__file__).parent / "config" / "logging.yaml"
# Логери модулів застосунку: їх рівень перевизначає LOG_LEVEL
APP_LOGGERS = ("app", "application", "adapters")


def configure_logging(path: Optional[str] = None, level: Optional[str] = None) -> Path:
    """Застосовує файл налаштувань. path — інший файл (або змінна LOG_CONFIG);
    level — рівень модулів застосунку замість указаного у файлі (або змінна LOG_LEVEL)."""
    config_path = Path(path or os.getenv("LOG_CONFIG") or DEFAULT_CONFIG)
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    # Теки для файлів логів (напр. logs/) мають існувати до створення обробників. Файл логів недоступний
    # (немає прав, диск заповнений) — застосунок працює далі з логами лише в консоль
    broken = {}
    for name, handler in config.get("handlers", {}).items():
        if "filename" in handler:
            try:
                Path(handler["filename"]).parent.mkdir(parents=True, exist_ok=True)
                with open(handler["filename"], "a", encoding="utf-8"):
                    pass
            except OSError as e:
                broken[name] = f"{handler['filename']}: {e}"
    for name in broken:
        del config["handlers"][name]
        for section in [config.get("root", {}), *config.get("loggers", {}).values()]:
            if name in section.get("handlers", []):
                section["handlers"] = [h for h in section["handlers"] if h != name]
    logging.config.dictConfig(config)
    attach_memory_logs()
    for name, why in broken.items():
        logging.getLogger("app").warning("Файл логів недоступний (%s) — пишемо лише в консоль", why)
    level = (level or os.getenv("LOG_LEVEL") or "").strip().upper()
    if level:
        if level not in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
            raise ValueError(f"LOG_LEVEL={level}: очікується DEBUG, INFO, WARNING або ERROR")
        for name in APP_LOGGERS:
            logging.getLogger(name).setLevel(level)
    logging.getLogger("app").info("Логи налаштовано з %s%s", config_path,
                                  f" (рівень застосунку {level})" if level else "")
    return config_path


class MemoryLogHandler(logging.Handler):
    """Останні записи логу в пам'яті — для журналу в UI (GET /api/logs). Ті самі записи, що йдуть у
    logs/app.log: рівні й логери з config/logging.yaml діють і тут."""

    def __init__(self, capacity: int = 2000):
        super().__init__(level=logging.DEBUG)
        from collections import deque
        self.records = deque(maxlen=capacity)
        self.seq = 0

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = record.getMessage()
            if record.exc_info and record.exc_info[1] is not None:
                msg += f" ({type(record.exc_info[1]).__name__}: {record.exc_info[1]})"
            self.seq += 1
            self.records.append({"seq": self.seq, "at": datetime.fromtimestamp(record.created, timezone.utc)
                                 .isoformat(timespec="milliseconds"), "level": record.levelname,
                                 "logger": record.name, "message": msg})
        except Exception:  # noqa: BLE001 — журнал у пам'яті не має права зламати логування
            pass

    def query(self, min_level: str = "INFO", after: int = 0, limit: int = 200, text: str = "") -> List[dict]:
        floor = logging.getLevelName(min_level.upper())
        floor = floor if isinstance(floor, int) else logging.INFO
        text = text.lower()
        out = [r for r in self.records if r["seq"] > after and logging.getLevelName(r["level"]) >= floor
               and (not text or text in r["message"].lower() or text in r["logger"].lower())]
        return out[-limit:][::-1]          # найновіші першими


MEMORY_LOGS = MemoryLogHandler()


def attach_memory_logs() -> MemoryLogHandler:
    """Під'єднати журнал у пам'яті до кореневого логера (один раз; і після dictConfig, який скидає обробники)."""
    root = logging.getLogger()
    if MEMORY_LOGS not in root.handlers:
        root.addHandler(MEMORY_LOGS)
    return MEMORY_LOGS


class SafeRotatingFileHandler(logging.handlers.RotatingFileHandler):
    """Файл логів, помилка запису в який (диск заповнений, файл видалено з-під процесу) не валить застосунок і
    не засипає консоль трасами на кожне повідомлення: одне попередження в stderr, далі тиша, доки запис
    знову не вдасться."""

    _failed = False
    _errors = 0

    def emit(self, record: logging.LogRecord) -> None:
        errors = self._errors
        super().emit(record)             # помилку запису ловить сам обробник і викликає handleError
        if self._failed and self._errors == errors:
            self._failed = False
            try:
                sys.stderr.write(f"Логи: запис у {self.baseFilename} відновлено\n")
            except Exception:  # noqa: BLE001
                pass

    def handleError(self, record: logging.LogRecord) -> None:
        self._errors += 1
        if not self._failed:
            self._failed = True
            err = sys.exc_info()[1]
            try:
                sys.stderr.write(f"Логи: не вдається писати у {self.baseFilename} ({err}) — "
                                 f"повідомлення йдуть лише в консоль\n")
            except Exception:  # noqa: BLE001
                pass

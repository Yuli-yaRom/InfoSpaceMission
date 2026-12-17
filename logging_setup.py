"""Налаштування логів із конфігураційного файлу (config/logging.yaml; опис рівнів — у самому файлі)."""
import logging
import logging.config
import os
from pathlib import Path
from typing import Optional

import yaml

DEFAULT_CONFIG = Path(__file__).parent / "config" / "logging.yaml"
# Логери модулів застосунку: їх рівень перевизначає LOG_LEVEL
APP_LOGGERS = ("app", "application", "adapters")


def configure_logging(path: Optional[str] = None, level: Optional[str] = None) -> Path:
    """Застосовує файл налаштувань. path — інший файл (або змінна LOG_CONFIG);
    level — рівень модулів застосунку замість указаного у файлі (або змінна LOG_LEVEL)."""
    config_path = Path(path or os.getenv("LOG_CONFIG") or DEFAULT_CONFIG)
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    # Теки для файлів логів (напр. logs/) мають існувати до створення обробників
    for handler in config.get("handlers", {}).values():
        if "filename" in handler:
            Path(handler["filename"]).parent.mkdir(parents=True, exist_ok=True)
    logging.config.dictConfig(config)
    level = (level or os.getenv("LOG_LEVEL") or "").strip().upper()
    if level:
        if level not in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
            raise ValueError(f"LOG_LEVEL={level}: очікується DEBUG, INFO, WARNING або ERROR")
        for name in APP_LOGGERS:
            logging.getLogger(name).setLevel(level)
    logging.getLogger("app").info("Логи налаштовано з %s%s", config_path,
                                  f" (рівень застосунку {level})" if level else "")
    return config_path

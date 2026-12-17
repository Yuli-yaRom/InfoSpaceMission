"""Логи налаштовуються з config/logging.yaml; INFO містить пошукові запити з їх статусом."""
import logging

import pytest
from fastapi.testclient import TestClient

from logging_setup import APP_LOGGERS, DEFAULT_CONFIG, configure_logging


@pytest.fixture
def isolated_logging(tmp_path, monkeypatch):
    """Файли логів — у тимчасовій теці; після тесту глобальні налаштування логування повертаються."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("LOG_LEVEL", raising=False)
    monkeypatch.delenv("LOG_CONFIG", raising=False)
    root = logging.getLogger()
    saved = (root.level, list(root.handlers))
    yield tmp_path
    for h in root.handlers:
        if h not in saved[1]:
            h.close()
    root.handlers[:] = saved[1]
    root.setLevel(saved[0])
    for name in APP_LOGGERS + ("uvicorn", "uvicorn.access", "sqlalchemy.engine", "elastic_transport.transport"):
        logging.getLogger(name).setLevel(logging.NOTSET)


def test_levels_come_from_config_file(isolated_logging):
    configure_logging(str(DEFAULT_CONFIG))
    assert logging.getLogger("application").getEffectiveLevel() == logging.INFO
    assert logging.getLogger("sqlalchemy.engine").getEffectiveLevel() == logging.WARNING
    assert not logging.getLogger("application.x").isEnabledFor(logging.DEBUG)


def test_info_goes_to_app_log_and_warnings_also_to_errors_log(isolated_logging):
    configure_logging(str(DEFAULT_CONFIG))
    logging.getLogger("application.demo").info("записано 1000 рядків")
    logging.getLogger("application.demo").warning("вузол недоступний")
    for h in logging.getLogger().handlers:
        h.flush()
    app_log = (isolated_logging / "logs" / "app.log").read_text(encoding="utf-8")
    errors_log = (isolated_logging / "logs" / "errors.log").read_text(encoding="utf-8")
    assert "записано 1000 рядків" in app_log and "вузол недоступний" in app_log
    assert "вузол недоступний" in errors_log and "записано 1000 рядків" not in errors_log


def test_log_level_env_switches_app_to_debug(isolated_logging, monkeypatch):
    monkeypatch.setenv("LOG_LEVEL", "debug")
    configure_logging(str(DEFAULT_CONFIG))
    for name in APP_LOGGERS:
        assert logging.getLogger(name).isEnabledFor(logging.DEBUG)
    # Сторонні бібліотеки лишаються на рівні з файлу
    assert not logging.getLogger("sqlalchemy.engine").isEnabledFor(logging.INFO)


def test_unknown_log_level_is_rejected(isolated_logging):
    with pytest.raises(ValueError):
        configure_logging(str(DEFAULT_CONFIG), level="LOUD")


def test_search_is_logged_at_info_with_status(caplog):
    from app import create_app
    with TestClient(create_app(run_generator=False)) as client, \
            caplog.at_level(logging.INFO, logger="application"):
        client.get("/api/search", params={"q": "landed"})
        client.get("/api/search", params={"q": "qwertyuiop"})
    messages = [r.getMessage() for r in caplog.records if r.name == "application.mission_services"]
    assert any("«landed»" in m and "Знайдено" in m and "MISS" in m for m in messages), messages
    assert any("«qwertyuiop»" in m and "Пусто" in m for m in messages), messages

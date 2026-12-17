"""tools/benchmark_suite.py не видаляє дані, якщо серія почалась не з порожньої БД."""
from tools.benchmark_suite import Suite


class _NoHttp:
    def __getattr__(self, name):
        raise AssertionError(f"не мало бути запиту {name} до API")


def test_delete_all_refuses_on_non_empty_database():
    s = Suite(_NoHttp(), 30, "3 воркери")
    s.start_rows = 190_000_000
    assert s.delete_all() is False
    s.start_rows = None
    assert s.delete_all() is False

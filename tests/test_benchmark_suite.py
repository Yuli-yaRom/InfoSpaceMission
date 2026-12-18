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


def test_short_cluster_plan_keeps_30_min_runs_and_trims_the_rest():
    from tools.benchmark_suite import Suite
    runs = []
    s = Suite(None, 30, "3 воркери")
    s.bench = lambda label, minutes, **kw: runs.append((label, minutes, kw.get("index_search", False)))
    s.pause = lambda minutes: runs.append(("пауза", minutes, False))
    s.delete_all = lambda: True
    s.short = True
    s.plan_cluster()
    assert runs[0][1] == 30 and not runs[0][2]                     # 30 хв без ES
    assert [r for r in runs if "UPDATE" in r[0]] == [runs[3]]      # одна модифікація
    assert runs[-1][1:] == (15, True)                              # з ES — 15 хв
    assert sum(m for _, m, _ in runs) == 30 + 3 + 5 + 10 + 15

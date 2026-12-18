#!/bin/sh
# Серія 30-хвилинних замірів запису на ПОРОЖНІЙ БД (docs/load_testing.md, розділи 4 і 7).
#
#   ./scripts/benchmark_suite.sh cluster [хвилин]   # 3 воркери: 4.1, 4.2, модифікації, з ES (~1 год 40 хв)
#   ./scripts/benchmark_suite.sh single  [хвилин]   # 1 вузол: 4.1, 4.2 (~40 хв)
#   SHORT=1 ./scripts/benchmark_suite.sh cluster    # одна модифікація, з ES 15 хв (~1 год)
#
# Робочий стек (docker compose, ваші дані) лише ЗУПИНЯЄТЬСЯ (stop, без видалення томів) — порти 8000/5432/9200
# потрібні тестовому — і запускається знову наприкінці. Заміри йдуть в окремому проєкті compose з власними
# порожніми томами: infospace-bench (3 воркери) або infospace-single (1 вузол). Після серії тестовий проєкт
# видаляється разом із томами (KEEP=1 — залишити). Результати — у logs/benchmarks.jsonl (видно в UI
# «Заміри») і logs/benchmark_suite.jsonl.
set -e
cd "$(dirname "$0")/.."
PLAN=${1:?cluster або single}
MINUTES=${2:-30}
case "$PLAN" in
  cluster) COMPOSE="docker compose -p infospace-bench -f docker-compose.yml" ;;
  single)  COMPOSE="docker compose -f docker-compose.single.yml" ;;
  *) echo "план: cluster або single" >&2; exit 2 ;;
esac

# .env з DATABASE_URL / CITUS_WORKERS спрямував би тестовий проєкт на іншу (можливо, робочу) БД
if [ -f .env ] && grep -qE '^(DATABASE_URL|CITUS_WORKERS)=' .env; then
  echo "У .env задано DATABASE_URL/CITUS_WORKERS — заміри пішли б не в порожню тестову БД. Приберіть їх на час серії." >&2
  exit 1
fi

echo "Зупиняю робочий стек (дані лишаються в томах)…"
docker compose stop
trap 'echo "Повертаю робочий стек…"; docker compose up -d' EXIT
# macOS: не дати комп'ютеру заснути посеред заміру (сон зупиняє Docker і псує цифри). Закрита кришка на
# батареї все одно приспить — тримайте на зарядці з відкритою кришкою
if command -v caffeinate >/dev/null; then caffeinate -dims -w $$ & fi

$COMPOSE up -d --build
until curl -sf -m 3 localhost:8000/api/stats >/dev/null; do sleep 3; done
$COMPOSE exec -T app python -m tools.benchmark_suite --plan "$PLAN" --minutes "$MINUTES" ${SHORT:+--short}

if [ "${KEEP:-0}" = "1" ]; then
  $COMPOSE stop
else
  $COMPOSE down -v
fi

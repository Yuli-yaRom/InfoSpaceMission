#!/bin/sh
# Інтеграційні тести на справжньому стеку (Citus + Elasticsearch + Redis + застосунок).
# Стек має працювати: docker compose up -d. Тести створюють і видаляють лише власні місії.
set -e
cd "$(dirname "$0")/.."
NETWORK=${COMPOSE_NETWORK:-infospacemission_default}
docker run --rm --network "$NETWORK" -v "$PWD":/src -w /src -e PYTHONDONTWRITEBYTECODE=1 \
  -e INTEGRATION_API_URL=${INTEGRATION_API_URL:-http://app:8000} \
  -e INTEGRATION_ES_URL=${INTEGRATION_ES_URL:-http://elasticsearch:9200} \
  -e INTEGRATION_DB_DSN=${INTEGRATION_DB_DSN:-postgresql://space:space@citus-coordinator:5432/space} \
  --entrypoint python infospacemission-app -m pytest -v -p no:cacheprovider tests/integration "$@"

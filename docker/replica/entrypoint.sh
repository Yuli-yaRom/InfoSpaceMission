#!/bin/sh
# Гаряча копія воркера Citus (потокова реплікація PostgreSQL, docs/replication.md).
# Порожній том -> pg_basebackup з PRIMARY_HOST: повна копія даних + standby.signal + primary_conninfo (-R),
# слот реплікації (-C -S), щоб primary не видалив WAL, поки копія відстає. Далі — звичайний старт PostgreSQL:
# у режимі standby він безперервно програє WAL з primary і відповідає лише на читання.
set -e
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  mkdir -p "$PGDATA" && chown postgres:postgres "$PGDATA" && chmod 700 "$PGDATA"
  echo "Репліка: чекаю $PRIMARY_HOST…"
  until gosu postgres pg_isready -h "$PRIMARY_HOST" -q; do sleep 2; done
  # Слот лишився від попередньої (обірваної) спроби — видалити, інакше -C відмовить
  gosu postgres psql -h "$PRIMARY_HOST" -U "$POSTGRES_USER" -d postgres -Atc \
    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active" >/dev/null
  echo "Репліка: копіюю $PRIMARY_HOST (pg_basebackup)…"
  gosu postgres pg_basebackup -h "$PRIMARY_HOST" -U "$POSTGRES_USER" -D "$PGDATA" \
    -X stream -R -C -S "$SLOT" --checkpoint=fast --progress
  echo "Репліка: копію зроблено, стартую як standby"
fi
exec docker-entrypoint.sh "$@"

#!/bin/bash
# Гаряча копія citus-worker-2 і перемикання на неї (docs/replication.md).
#
#   ./scripts/replica.sh start      # налаштувати primary, створити копію (pg_basebackup ~32 ГБ) і запустити standby
#   ./scripts/replica.sh status     # стан реплікації: відставання в байтах і секундах
#   ./scripts/replica.sh failover   # worker-2 відмовив: підвищити копію і віддати їй ім'я citus-worker-2
#   ./scripts/replica.sh failback   # повернути ролі: worker-2 — primary, копія — знову standby (pg_rewind)
#
# Перемикання не чіпає метадані Citus і застосунок: копія забирає мережеве ім'я citus-worker-2 (alias у мережі
# Docker), тож координатор і черга генератора просто перепідключаються до того самого імені.
set -e
cd "$(dirname "$0")/.."
NET=${NET:-infospacemission_default}
DC="docker compose --profile replica"
API=${API:-localhost:8000/api}
P=citus-worker-2 R=citus-worker-2-replica
psqlc() { $DC exec -T "$1" psql -U space -d space -Atc "$2"; }
cid() { $DC ps -aq "$1"; }

allow_replication() {   # дозволити реплікаційні з'єднання з мережі compose (типовий pg_hba — лише localhost)
  $DC exec -T "$1" sh -c 'grep -q "^host replication all all trust" "$PGDATA/pg_hba.conf" ||
    echo "host replication all all trust" >> "$PGDATA/pg_hba.conf"'
  psqlc "$1" "SELECT pg_reload_conf()" >/dev/null
}

wait_clean() {   # pg_rewind вимагає чисто зупинений вузол: чекаємо, поки контрольна точка зупинки допишеться
  for i in $(seq 1 60); do
    st=$(docker run --rm -v "$1":/d infospacemission-citus:12.1.6 gosu postgres \
         /usr/lib/postgresql/16/bin/pg_controldata /d | sed -n 's/^Database cluster state: *//p')
    [ "$st" = "shut down" ] && return 0
    sleep 2
  done
  echo "Том $1 не зупинено чисто (стан: $st) — failback перервано, нічого не змінено" >&2; exit 1
}

status() {
  for n in $P $R; do
    if [ -z "$($DC ps -q --status running $n)" ]; then echo "$n: зупинено"; continue; fi
    role=$(psqlc $n "SELECT CASE WHEN pg_is_in_recovery() THEN 'standby' ELSE 'primary' END")
    echo "$n: $role"
    if [ "$role" = primary ]; then
      psqlc $n "SELECT '  → ' || application_name || ' ' || state || ', відставання ' ||
                pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)) || ', ' ||
                coalesce(replay_lag::text, '0') FROM pg_stat_replication"
    else
      psqlc $n "SELECT '  програно WAL до ' || pg_last_wal_replay_lsn() || ', остання транзакція ' ||
                coalesce(round(extract(epoch FROM now() - pg_last_xact_replay_timestamp()))::text || ' с тому', '—')"
    fi
  done
  echo "ім'я citus-worker-2 веде на: $(docker run --rm --network $NET busybox nslookup citus-worker-2 2>/dev/null | awk '/^Address/ && !/:53$/ {print $2}' | xargs)"
}

case "${1:-status}" in
  start)
    allow_replication $P
    $DC up -d $R
    echo "Копіювання йде у фоні: docker compose --profile replica logs -f $R"
    until [ "$(docker inspect -f '{{.State.Health.Status}}' "$(cid $R)" 2>/dev/null)" = healthy ]; do sleep 10; done
    status ;;
  status) status ;;
  failover)
    if [ -n "$($DC ps -q --status running $P)" ]; then
      echo "$P ще працює — зупиняю його (імітація відмови; інакше два primary з одним іменем)"
      $DC stop -t 120 $P
    fi
    T0=$(date +%s)
    psqlc $R "SELECT pg_promote(wait => true)" >/dev/null
    docker network disconnect $NET "$(cid $R)"
    docker network connect --alias citus-worker-2 --alias $R $NET "$(cid $R)"
    echo "Копію підвищено до primary і віддано ім'я citus-worker-2 за $(( $(date +%s) - T0 )) с"
    echo "УВАГА: не запускайте старий $P (docker compose up / start) до failback — буде два primary"
    status ;;
  failback)
    # Підвищена копія ($R) — primary з усіма даними. worker-2 НЕ можна просто запустити як primary: він не має
    # рядків, записаних на копію після failover. Тому: worker-2 наздоганяє копію як standby, потім на кілька
    # секунд — пауза генератора, відставання 0 байт, і лише тоді ролі міняються
    T0=$(date +%s)
    if ! psqlc $R "SELECT 1 FROM pg_stat_replication WHERE application_name = 'worker2' AND state = 'streaming'" \
         2>/dev/null | grep -q 1; then
      # 1) worker-2 -> standby копії під тимчасовим іменем (координатор не бачить двох citus-worker-2)
      $DC stop -t 120 $P >/dev/null 2>&1 || true
      wait_clean infospacemission_citus_worker2
      docker run --rm --network $NET -v infospacemission_citus_worker2:/d infospacemission-citus:12.1.6 sh -c \
        "gosu postgres pg_rewind -D /d --source-server='host=$R user=space dbname=space' --progress &&
         gosu postgres touch /d/standby.signal &&
         echo \"primary_conninfo = 'host=$R user=space dbname=space application_name=worker2'\" >> /d/postgresql.auto.conf"
      docker network disconnect $NET "$(cid $P)" || true
      docker network connect --alias citus-worker-2-standby $NET "$(cid $P)"
      $DC start $P
    fi
    until psqlc $R "SELECT 1 FROM pg_stat_replication WHERE application_name = 'worker2' AND state = 'streaming'
                    AND pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) < 1048576" 2>/dev/null | grep -q 1; do sleep 2; done
    echo "worker-2 наздогнав копію (standby). Пауза генератора на час перемикання"
    # 2) пауза запису -> відставання рівно 0 -> копію зупинено -> worker-2 primary з іменем citus-worker-2
    SETTINGS=$(curl -s $API/generator | python3 -c "import json,sys; s=json.load(sys.stdin)['settings']; print(json.dumps(s))")
    curl -s -X PUT $API/generator -H 'Content-Type: application/json' -d '{"docs_per_second": 0, "max_speed": false}' >/dev/null
    for i in $(seq 1 60); do
      [ "$(curl -s $API/generator | python3 -c "import json,sys; print(json.load(sys.stdin)['memory_pending'])")" = 0 ] && break; sleep 1
    done
    for i in $(seq 1 60); do
      psqlc $R "SELECT 1 FROM pg_stat_replication WHERE application_name = 'worker2'
                AND replay_lsn = pg_current_wal_lsn()" | grep -q 1 && break; sleep 1
    done
    LAST=$(psqlc $R "SELECT pg_current_wal_lsn()")
    $DC kill $R >/dev/null 2>&1        # усе вже на worker-2 (відставання 0) — чиста зупинка не потрібна
    psqlc $P "SELECT pg_last_wal_replay_lsn() >= '$LAST'::pg_lsn" | grep -q t || {
      echo "worker-2 не має всього WAL до $LAST — зупиняюсь, копія лишається основною: $DC start $R" >&2; exit 1; }
    psqlc $P "SELECT pg_promote(wait => true)" >/dev/null
    docker network disconnect $NET "$(cid $P)"
    docker network connect --alias citus-worker-2 --alias $P $NET "$(cid $P)"
    curl -s -X PUT $API/generator -H 'Content-Type: application/json' -d "$SETTINGS" >/dev/null
    echo "worker-2 знову primary з усіма даними (до $LAST) за $(( $(date +%s) - T0 )) с; генератор відновлено"
    # 3) копію перебудовано заново з worker-2 (pg_basebackup, ~3 хв) — вона знову standby
    $DC rm -sf $R >/dev/null 2>&1
    docker volume rm infospacemission_citus_worker2_replica >/dev/null
    psqlc $P "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'worker2_replica'" >/dev/null
    allow_replication $P
    $DC up -d $R >/dev/null 2>&1
    echo "Копія перебудовується у фоні (~3 хв): ./scripts/replica.sh status"
    sleep 5; status ;;
  *) echo "команда: start | status | failover | failback" >&2; exit 2 ;;
esac

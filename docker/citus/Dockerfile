# Citus 12.1 зібраний під архітектуру хоста (arm64 на Apple Silicon, amd64 деінде).
#
# Навіщо: офіційний citusdata/citus:12.1 існує лише для amd64. На Mac з Apple Silicon Docker запускає його
# через емуляцію x86 (Rosetta) — це працює, але помітно повільніше (на 66 ГБ: повний count(*) нативно — 20 с).
# Повільні вузли довше відповідають на healthcheck, а саме обірваний по тайм-ауту healthcheck і валив
# PostgreSQL (див. init: true у docker-compose.yml). Причина аварій — не емуляція, тож на amd64-машинах
# цей образ рівнозначний офіційному.
#
# Ті самі версії, що й в офіційному образі: Citus 12.1.6, PostgreSQL 16 (остання мінорна версія — її
# встановлює postgresql-server-dev-16 з репозиторію PGDG; мінорні версії сумісні за форматом даних),
# Debian bookworm / glibc 2.36. Тож наявні томи з даними відкриваються без змін (формат файлів x86_64 і arm64 однаковий,
# порядок сортування тексту — той самий glibc).
FROM postgres:16-bookworm

ARG CITUS_VERSION=12.1.6
ENV CITUS_VERSION=${CITUS_VERSION}

RUN set -eux; \
    buildDeps="build-essential autoconf flex bison curl ca-certificates postgresql-server-dev-16 \
               libcurl4-openssl-dev liblz4-dev libzstd-dev libkrb5-dev libssl-dev libselinux1-dev \
               libxslt1-dev libpam0g-dev libreadline-dev zlib1g-dev libicu-dev"; \
    apt-get update; \
    apt-get install -y --no-install-recommends $buildDeps; \
    curl -fsSL "https://github.com/citusdata/citus/archive/refs/tags/v${CITUS_VERSION}.tar.gz" | tar -xz -C /tmp; \
    cd "/tmp/citus-${CITUS_VERSION}"; \
    ./configure; \
    make -j"$(nproc)"; \
    make install; \
    cd /; rm -rf "/tmp/citus-${CITUS_VERSION}"; \
    # бібліотеки, потрібні citus.so під час роботи (без -dev пакетів)
    apt-mark manual libcurl4 liblz4-1 libzstd1; \
    apt-get purge -y --auto-remove $buildDeps; \
    rm -rf /var/lib/apt/lists/*

# Як в офіційному образі: citus завантажується при старті, а в новій БД одразу створюється розширення
RUN echo "shared_preload_libraries='citus'" >> /usr/share/postgresql/postgresql.conf.sample
COPY 001-create-citus-extension.sql /docker-entrypoint-initdb.d/

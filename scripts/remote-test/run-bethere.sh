#!/usr/bin/env bash
set -euo pipefail
# 从独立票务配置启动本机 JVM。调用方负责在启动前构建制品。
state=${BETHERE_STATE_DIR:-"$HOME/voucherx-runner/state/bethere"}
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
source "$state/.env"
export SPRING_DATASOURCE_URL="jdbc:mysql://127.0.0.1:${BETHERE_MYSQL_PORT:-13316}/${BETHERE_DB_NAME:-bethere}"
export SPRING_DATASOURCE_USERNAME="${BETHERE_DB_USER:-bethere}"
export SPRING_DATASOURCE_PASSWORD="${BETHERE_DB_PASSWORD:?}"
export BETHERE_REDIS_URI="redis://127.0.0.1:${BETHERE_REDIS_PORT:-16389}"
export BETHERE_MQ_NAMESERVER="127.0.0.1:${BETHERE_ROCKETMQ_NAMESRV_PORT:-19876}"
export BETHERE_PAYMENT_CHANNELBASEURL="${BETHERE_PAYMENT_CHANNELBASEURL:-http://127.0.0.1:${BETHERE_CHANNEL_PORT:-18090}}"
exec java -jar "$root/target/bethere-0.1.0-SNAPSHOT.jar" \
    --spring.profiles.active=dev --server.port="${BETHERE_PLATFORM_PORT:-18089}" \
    --spring.config.additional-location="optional:file:$state/application.properties" "$@"

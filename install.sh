#!/usr/bin/env bash
# Установщик сервера «Тихий» (tiho-server) для Linux amd64.
#
# Что делает:
#   - бинарник tiho-server → /opt/tiho-server/tiho-server
#   - конфиги (config.json, users.json, chats.json) → /etc/tiho-server/
#   - данные (медиа, аватарки, profiles.json, groups.json) → /var/lib/tiho-server/
#   - systemd-юнит tiho-server.service + запуск
#
# Сервер самодостаточен: бот и клиент устанавливаются отдельно
# (для бота см. https://github.com/roman-laptev/tiho-bot).
#
# Неинтерактивный режим — переменные окружения:
#   TIHO_LISTEN_ADDR  адрес прослушивания (по умолчанию :8080)
#   TIHO_REDIS_ADDR   адрес Redis (по умолчанию 127.0.0.1:6379)
#   TIHO_USERS        пользователи "alice:secret,bob:secret"
#                     (если не задано и users.json нет — берётся пример)
#   TIHO_CHATS        чаты "dm:alice:bob=alice,bob;grp:team=alice,bob"
#                     (если не задано и chats.json нет — берётся пример)
#   TIHO_BIN          путь к уже скачанному бинарнику tiho-server
#
# Флаги:
#   --no-start   установить, но не запускать systemd-юнит (для контейнеров/тестов)
#   --help       справка

set -euo pipefail

VERSION="1.2.0"
REPO="roman-laptev/tiho-server"
ASSET="tiho-server_${VERSION}_linux_amd64"
UNIT_NAME="tiho-server"

PREFIX="/opt/${UNIT_NAME}"
CONF_DIR="/etc/${UNIT_NAME}"
DATA_DIR="/var/lib/${UNIT_NAME}"
SVC_USER="tiho"
SVC_GROUP="tiho"

NO_START=0
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# ---------- вспомогательные функции ----------

log()  { printf '==> %s\n' "$*"; }
warn() { printf 'ВНИМАНИЕ: %s\n' "$*" >&2; }
die()  { printf 'ОШИБКА: %s\n' "$*" >&2; exit 1; }

usage() {
  sed -n '2,24p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
  exit 0
}

# Экранирование строки для JSON (кавычки и обратный слэш).
json_escape() {
  printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g'
}

# Проверка, что порт host:port принимает TCP-соединения (до 2 секунд).
tcp_open() {
  local host="$1" port="$2"
  timeout 2 bash -c "exec 3<>/dev/tcp/${host}/${port}" 2>/dev/null
}

# Разбор адреса host:port (для проверки Redis).
split_host_port() {
  local addr="$1" host port
  if [[ "$addr" =~ ^\[(.*)\]:([0-9]+)$ ]]; then
    host="${BASH_REMATCH[1]}"; port="${BASH_REMATCH[2]}"
  elif [[ "$addr" =~ ^(.*):([0-9]+)$ ]]; then
    host="${BASH_REMATCH[1]}"; port="${BASH_REMATCH[2]}"
  else
    host="$addr"; port=""
  fi
  [[ -z "$host" ]] && host="127.0.0.1"
  printf '%s %s\n' "$host" "$port"
}

have_systemd() {
  [[ -d /run/systemd/system ]] && command -v systemctl >/dev/null 2>&1
}

# ---------- разбор аргументов ----------

while [[ $# -gt 0 ]]; do
  case "$1" in
    --no-start) NO_START=1; shift ;;
    -h|--help)  usage ;;
    *) die "неизвестный аргумент: $1 (см. --help)" ;;
  esac
done

[[ $EUID -eq 0 ]] || die "запустите от root: sudo ./install.sh"
[[ "$(uname -s)" == "Linux" ]] || die "поддерживается только Linux"
[[ "$(uname -m)" == "x86_64" ]] || die "поддерживается только amd64 (x86_64), обнаружено: $(uname -m)"

LISTEN_ADDR="${TIHO_LISTEN_ADDR:-:8080}"
REDIS_ADDR="${TIHO_REDIS_ADDR:-127.0.0.1:6379}"

# ---------- поиск или скачивание бинарника ----------

TMP_DIR=""
cleanup() { if [[ -n "$TMP_DIR" ]]; then rm -rf "$TMP_DIR"; fi; }
trap cleanup EXIT

find_binary() {
  local cand
  for cand in "${TIHO_BIN:-}" \
              "${SCRIPT_DIR}/tiho-server" \
              "${SCRIPT_DIR}/${ASSET}" \
              "${PREFIX}/tiho-server"; do
    if [[ -n "$cand" && -f "$cand" ]]; then
      printf '%s\n' "$cand"
      return 0
    fi
  done
  return 1
}

BIN_SRC=""
if BIN_SRC="$(find_binary)"; then
  log "бинарник: ${BIN_SRC}"
else
  URL="https://github.com/${REPO}/releases/download/v${VERSION}/${ASSET}"
  command -v curl >/dev/null 2>&1 || die "бинарник не найден рядом со скриптом, а curl отсутствует — скачайте ${ASSET} вручную"
  TMP_DIR="$(mktemp -d)"
  BIN_SRC="${TMP_DIR}/tiho-server"
  log "скачиваю ${URL}"
  curl -fL --retry 3 -o "${BIN_SRC}" "${URL}" || die "не удалось скачать бинарник"
  chmod +x "${BIN_SRC}"
fi

# ---------- системный пользователь и каталоги ----------

log "пользователь ${SVC_USER}"
if ! getent group "$SVC_GROUP" >/dev/null; then
  groupadd --system "$SVC_GROUP"
fi
if ! id -u "$SVC_USER" >/dev/null 2>&1; then
  useradd --system --gid "$SVC_GROUP" --home-dir "$DATA_DIR" \
          --no-create-home --shell /usr/sbin/nologin "$SVC_USER"
fi

log "каталоги: ${PREFIX}, ${CONF_DIR}, ${DATA_DIR}"
install -d -m 0755 -o root -g root "$PREFIX"
install -d -m 0750 -o root -g "$SVC_GROUP" "$CONF_DIR"
install -d -m 0750 -o "$SVC_USER" -g "$SVC_GROUP" "$DATA_DIR"
install -d -m 0750 -o "$SVC_USER" -g "$SVC_GROUP" "${DATA_DIR}/media"
install -d -m 0750 -o "$SVC_USER" -g "$SVC_GROUP" "${DATA_DIR}/avatars"

log "устанавливаю бинарник в ${PREFIX}/tiho-server"
install -m 0755 -o root -g root "${BIN_SRC}" "${PREFIX}/tiho-server"

# ---------- config.json ----------

CONF_FILE="${CONF_DIR}/config.json"
if [[ -f "$CONF_FILE" ]]; then
  log "config.json уже существует — не трогаю (${CONF_FILE})"
else
  log "создаю ${CONF_FILE}"
  cat > "$CONF_FILE" <<EOF
{
  "listen_addr": "${LISTEN_ADDR}",
  "redis_addr": "${REDIS_ADDR}",
  "users_file": "${CONF_DIR}/users.json",
  "chats_file": "${CONF_DIR}/chats.json",
  "profiles_file": "${DATA_DIR}/profiles.json",
  "groups_file": "${DATA_DIR}/groups.json",
  "buffer": {
    "TTL": 259200000000000,
    "MaxBytes": 5242880,
    "MaxMsgs": 128,
    "GlobalMax": 524288000
  },
  "reaction_buffer": {
    "TTL": 259200000000000,
    "MaxMsgs": 32
  },
  "rate_limit": {
    "MsgPerSec": 10, "MsgBurst": 20,
    "AckPerSec": 20, "AckBurst": 50,
    "ReadPerSec": 5, "ReadBurst": 10,
    "PresencePerSec": 2, "PresenceBurst": 5,
    "ReactionPerSec": 2, "ReactionBurst": 4,
    "PreAuthConnsPerMin": 20, "PreAuthBurst": 5,
    "MaxUnauthSocketsPerIP": 5,
    "MaxTotalConns": 1024,
    "MaxFrameBytes": 131072
  },
  "turn": {
    "enabled": true,
    "listen_addr": ":3478",
    "public_ip": "",
    "relay_port_range": "49152-65535",
    "realm": "tiho.local",
    "allow_private_peers": false,
    "urls": []
  },
  "media": {
    "root": "${DATA_DIR}/media",
    "ttl_hours": 72,
    "max_file_size_mb": 64,
    "quota_mb": 128,
    "rate_per_min": 8,
    "cleanup_interval_min": 60,
    "avatars_root": "${DATA_DIR}/avatars"
  }
}
EOF
  chown root:"$SVC_GROUP" "$CONF_FILE"
  chmod 0640 "$CONF_FILE"
fi

# ---------- users.json ----------

USERS_FILE="${CONF_DIR}/users.json"
if [[ -f "$USERS_FILE" ]]; then
  log "users.json уже существует — не трогаю (${USERS_FILE})"
elif [[ -n "${TIHO_USERS:-}" ]]; then
  log "создаю ${USERS_FILE} из TIHO_USERS"
  {
    printf '[\n'
    first=1
    IFS=',' read -ra items <<< "$TIHO_USERS"
    for item in "${items[@]}"; do
      [[ -z "$item" ]] && continue
      if [[ "$item" != *:* ]]; then
        die "TIHO_USERS: ожидается id:secret, получено '${item}'"
      fi
      id="${item%%:*}"; secret="${item#*:}"
      [[ -z "$id" || -z "$secret" ]] && die "TIHO_USERS: пустой id или secret в '${item}'"
      [[ $first -eq 0 ]] && printf ',\n'
      first=0
      printf '  {"client_id": "%s", "secret": "%s"}' "$(json_escape "$id")" "$(json_escape "$secret")"
    done
    printf '\n]\n'
  } > "$USERS_FILE"
  chown root:"$SVC_GROUP" "$USERS_FILE"
  chmod 0640 "$USERS_FILE"
else
  log "создаю ${USERS_FILE} из примера (СМЕНИТЕ пароли!)"
  cat > "$USERS_FILE" <<'EOF'
[
  {"client_id": "alice", "secret": "alice-secret-change-me"},
  {"client_id": "bob", "secret": "bob-secret-change-me"},
  {"client_id": "DeepSeek", "secret": "deepseek-secret-change-me"},
  {"client_id": "carol", "secret": "carol-secret-change-me"}
]
EOF
  chown root:"$SVC_GROUP" "$USERS_FILE"
  chmod 0640 "$USERS_FILE"
  warn "в users.json пароли из примера — отредактируйте ${USERS_FILE} перед реальным использованием"
fi

# ---------- chats.json ----------

CHATS_FILE="${CONF_DIR}/chats.json"
if [[ -f "$CHATS_FILE" ]]; then
  log "chats.json уже существует — не трогаю (${CHATS_FILE})"
elif [[ -n "${TIHO_CHATS:-}" ]]; then
  log "создаю ${CHATS_FILE} из TIHO_CHATS"
  {
    printf '[\n'
    first=1
    IFS=';' read -ra entries <<< "$TIHO_CHATS"
    for entry in "${entries[@]}"; do
      [[ -z "$entry" ]] && continue
      if [[ "$entry" != *=* ]]; then
        die "TIHO_CHATS: ожидается chat_id=user1,user2, получено '${entry}'"
      fi
      chat_id="${entry%%=*}"; members="${entry#*=}"
      [[ -z "$chat_id" || -z "$members" ]] && die "TIHO_CHATS: пустой chat_id или участники в '${entry}'"
      [[ $first -eq 0 ]] && printf ',\n'
      first=0
      printf '  {"chat_id": "%s", "members": [' "$(json_escape "$chat_id")"
      mfirst=1
      IFS=',' read -ra mems <<< "$members"
      for m in "${mems[@]}"; do
        [[ -z "$m" ]] && continue
        [[ $mfirst -eq 0 ]] && printf ', '
        mfirst=0
        printf '"%s"' "$(json_escape "$m")"
      done
      printf ']}'
    done
    printf '\n]\n'
  } > "$CHATS_FILE"
  chown root:"$SVC_GROUP" "$CHATS_FILE"
  chmod 0640 "$CHATS_FILE"
else
  log "создаю ${CHATS_FILE} из примера"
  cat > "$CHATS_FILE" <<'EOF'
[
  {"chat_id": "dm:alice:bob", "members": ["alice", "bob"]},
  {"chat_id": "dm:DeepSeek:alice", "members": ["DeepSeek", "alice"]},
  {"chat_id": "dm:DeepSeek:bob", "members": ["DeepSeek", "bob"]},
  {"chat_id": "dm:carol:alice", "members": ["carol", "alice"]},
  {"chat_id": "dm:carol:bob", "members": ["carol", "bob"]},
  {"chat_id": "grp:team", "members": ["alice", "bob", "DeepSeek", "carol"]},
  {"chat_id": "grp:trio", "members": ["alice", "bob", "carol"]}
]
EOF
  chown root:"$SVC_GROUP" "$CHATS_FILE"
  chmod 0640 "$CHATS_FILE"
fi

# ---------- systemd-юнит ----------

UNIT_FILE="/etc/systemd/system/${UNIT_NAME}.service"
log "создаю ${UNIT_FILE}"
cat > "$UNIT_FILE" <<EOF
[Unit]
Description=Тихий — сервер (WebSocket-relay и HTTP медиа)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${SVC_USER}
Group=${SVC_GROUP}
WorkingDirectory=${DATA_DIR}
Environment=CONFIG=${CONF_FILE}
ExecStart=${PREFIX}/tiho-server
Restart=on-failure
RestartSec=2
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ReadWritePaths=${DATA_DIR}
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
EOF
chmod 0644 "$UNIT_FILE"

# ---------- проверка Redis (не обязателен) ----------

read -r REDIS_HOST REDIS_PORT <<< "$(split_host_port "$REDIS_ADDR")"
if [[ -n "$REDIS_PORT" ]] && tcp_open "$REDIS_HOST" "$REDIS_PORT"; then
  log "Redis доступен на ${REDIS_ADDR} (полный режим, offline-буфер работает)"
else
  warn "Redis недоступен на ${REDIS_ADDR}: сервер запустится в деградации (online-доставка есть, offline-буфер — нет)."
  warn "Поднять Redis: docker run -d --name redis --restart unless-stopped -p 6379:6379 redis --maxmemory-policy noeviction"
fi

# ---------- запуск ----------

if [[ $NO_START -eq 1 ]]; then
  log "установка завершена (--no-start: юнит не запускаю)"
  log "запустить вручную: systemctl daemon-reload && systemctl enable --now ${UNIT_NAME}"
  exit 0
fi

if have_systemd; then
  log "запускаю ${UNIT_NAME}.service"
  systemctl daemon-reload
  systemctl enable "${UNIT_NAME}.service" >/dev/null
  systemctl restart "${UNIT_NAME}.service"
  sleep 1
  systemctl --no-pager --full status "${UNIT_NAME}.service" || true
  log "логи: journalctl -u ${UNIT_NAME} -f"
else
  warn "systemd не обнаружен (контейнер?) — установка на диск завершена, юнит записан в ${UNIT_FILE}"
  warn "запустить вручную: CONFIG=${CONF_FILE} ${PREFIX}/tiho-server"
fi

cat <<EOF

Сервер установлен.
  конфиг:       ${CONF_FILE}
  пользователи: ${USERS_FILE}
  чаты:         ${CHATS_FILE}
  данные:       ${DATA_DIR}
  юнит:         ${UNIT_NAME}.service
  порт:         ${LISTEN_ADDR}

Дальше:
  1) отредактируйте пользователей и чаты (${USERS_FILE}, ${CHATS_FILE});
  2) если меняли файлы — перезапустите: systemctl restart ${UNIT_NAME};
  3) откройте порты в файрволе: 8080/tcp, а для звонков — 3478/udp и
     диапазон relay-портов 49152-65535/udp (см. INSTALL.md);
  4) опционально — установите бота «DeepSeek»:
     https://github.com/roman-laptev/tiho-bot (см. INSTALL.md там).
EOF

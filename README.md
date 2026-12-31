# Сервер «Тихого мессенджера»

WebSocket-relay для мессенджера с 1:1-чатами и группами плюс HTTP для медиа,
аватарок и pre-key bundle'ов. История — только на клиентах, сервер хранит
транзитный `msg`-буфер (TTL), `read_hwm` (high-water mark прочтения),
`seq`-счётчики, presence, название/аватарку групп и pre-key bundle'ы.
`payload` не парсится: переписка шифруется E2E (libsignal, `enc: "signal"` /
`"skdm"`; медиа — AES-256-GCM отдельным ключом внутри E2E-сообщения).

Полный контракт — в [PROTOCOL.md](PROTOCOL.md) (кадры, группы, E2E, медиа,
ошибки), обоснования решений — в [ARCHITECTURE.md](ARCHITECTURE.md).

## Релизы

Последний релиз: [v1.3.1](https://github.com/roman-laptev/tiho-server/releases/latest)
— бинарник `tiho-server_1.3.1_linux_amd64`, `install.sh`, SHA256-суммы
(в 1.3.1 — лимит аватарки поднят до 512 КБ; в 1.3.0 — флаг `video` в
сигналинге видеозвонков 1:1; в 1.2.0 — сигналинг голосовых звонков 1:1 и
встроенный TURN-сервер).

Установка на сервер (Linux amd64, Go не нужен):

    curl -fLO https://github.com/roman-laptev/tiho-server/releases/latest/download/install.sh
    chmod +x install.sh
    sudo ./install.sh

Скрипт ставит бинарник, создаёт systemd-юнит и конфиги. Подробно —
[INSTALL.md](INSTALL.md).

## Требования

- Go 1.24+ (зависимость `github.com/pion/turn/v5` для встроенного TURN)
- Redis 7+ (опционально; без него сервер работает в деградации: online-доставка жива, offline — `buffer_unavailable`)

## Запуск

### С Redis (полный режим)

    docker run -d --name redis -p 6379:6379 redis --maxmemory-policy noeviction
    cp users.example.json users.json
    cp chats.example.json chats.json
    cp config.example.json config.json
    go mod tidy
    go run ./cmd/server -v

### Без Redis (деградация)

    cp users.example.json users.json
    cp chats.example.json chats.json
    cp config.example.json config.json
    go run ./cmd/server -v

В логе будет `redis unavailable: ... (degraded mode)`. Online-доставка работает,
offline — ошибка `buffer_unavailable`.

### Docker Compose

    cp users.example.json users.json
    cp chats.example.json chats.json
    cp config.example.json config.json
    docker compose up --build

## Флаг `-v` (verbose)

Логирует кадры протокола и события:

    2026-10-30T18:00:00Z null connection opened
    2026-10-30T18:00:00Z null > {"type":"auth",...}       ← от клиента
    2026-10-30T18:00:00Z alice connected
    2026-10-30T18:00:00Z alice < {"type":"auth_ok",...}   ← к клиенту
    2026-10-30T18:00:01Z alice > {"type":"msg",...}
    2026-10-30T18:00:01Z alice < {"type":"msg_result",...}
    2026-10-30T18:00:01Z bob   < {"type":"msg",...}

- `>` — от клиента (клиент отправил на сервер)
- `<` — к клиенту (сервер отправил клиенту)
- `null` — для неавторизованных

## Тесты

    go test ./... -v

Тесты по пакетам: `internal/hub` (auth, presence, online-доставка, `ack`,
`read`, `unknown_chat`, rate_limit, supersede, offline-буфер, дедуп `seen`,
`read_hwm`, группы, `key_request`, `typing`, звонки `call_*`), `internal/groups`,
`internal/keystore`, `internal/media`, `internal/profile`, `internal/seq`,
`internal/turn` (аутентификация, permission-фильтр, STUN Binding, Allocate).

Тесты с Redis (`TestOfflineBuffer`, `TestSeenDedup`, `TestReadHWMPersisted`)
**скипаются**, если Redis недоступен (`t.Skip`). Так что `go test` работает и без Redis,
просто пропускает Redis-сценарии.

## Конфигурация

`config.json` (путь можно переопределить через env `CONFIG`):

- `listen_addr` — адрес сервера (по умолчанию `:8080`)
- `redis_addr` — адрес Redis (`127.0.0.1:6379`)
- `users_file` / `chats_file` — статические списки пользователей и чатов
- `buffer` — лимиты `msg`-буфера (`TTL`, `MaxBytes`, `MaxMsgs`, `GlobalMax`)
- `rate_limit` — лимиты token bucket (см. PROTOCOL.md §14)
- `turn` — встроенный TURN-сервер для голосовых звонков 1:1 (UDP, он же STUN):
  `enabled` (`true`), `listen_addr` (`:3478`), `public_ip` (пусто —
  автоопределение; за NAT — внешний IP), `relay_port_range` (`49152-65535`),
  `realm` (`tiho.local`), `allow_private_peers` (`false`), `urls` (URL
  ICE-серверов для `auth_ok.ice_servers`; пусто — авто из `public_ip` и
  порта `listen_addr`). Аутентификация —
  `username = client_id`, `credential = secret` (тот же bearer-токен).
  Файрвол: UDP 3478 + UDP-диапазон relay-портов (см. INSTALL.md, ARCHITECTURE.md §14)
- `media` — медиа-слой: `root` (каталог blob'ов), `ttl_hours` (TTL по mtime),
  `max_file_size_mb`, `quota_mb` (на пользователя), `rate_per_min`,
  `cleanup_interval_min` (период janitor'а). Redis для медиа **не нужен**:
  владелец, чаты и квота хранятся в `.meta` рядом с файлами и
  восстанавливаются в память при старте (см. ARCHITECTURE.md §8).

`users.json` и `chats.json` — админские статические файлы. В репозиторий не коммитятся
(в `.gitignore`); шаблоны — `users.example.json`, `chats.example.json`.

## HTTP-эндпоинты

Все, кроме WebSocket, требуют `Authorization: Bearer <token>`.

- `GET /ws` — WebSocket с кадрами протокола (см. [PROTOCOL.md](PROTOCOL.md)).
- `POST /keys` — публикация своего pre-key bundle (тело — JSON, ≤64 КБ,
  лимит 10/мин на пользователя).
- `GET /keys/{client_id}` — скачивание bundle собеседника (404 — ключей нет).
- `POST /media?sha256=<оригинал>&blob_sha256=<тело>` — upload медиа
  (E2E-шифротекст; `sha256` — ключ дедупа, `blob_sha256` — проверка целостности).
- `GET /media/{sha256}` — download медиа (доступ по общему чату),
  `HEAD /media/{sha256}` — проверка наличия,
  `POST /media/{sha256}/touch` — продлить TTL (только владелец).
- `PUT /avatar` — загрузка аватарки (JPEG-квадрат ≤512 КБ), `GET /avatar/{sha256}` —
  скачивание (доступ по общему чату).
- `GET /avatar/` и `/media/` без параметров — 404.

## Проверка через wscat

    npm i -g wscat
    wscat -c ws://localhost:8080/ws
    > {"type":"auth","proto_version":1,"token":"alice-secret-change-me"}

Должен прийти `auth_ok`. Подключите второго (`bob`) в другом терминале — первый получит
`presence` про `bob:true`.

## Что НЕ делает сервер

- Не хранит историю сообщений (только транзитный `msg`-буфер с TTL).
- Не парсит и не расшифровывает `payload`.
- Не поддерживает мультиустройство (одно соединение на `client_id`).
- Не создаёт чаты в рантайме: состав задаёт админ в `chats.json`. Название и
  аватарку группы клиент менять может (`group_update` → `groups.json`).

Подробнее — PROTOCOL.md §12.

## Структура

    cmd/server/main.go        — точка входа, флаг -v, HTTP-маршруты, graceful shutdown
    internal/protocol/        — типы кадров, коды ошибок
    internal/conn/            — одно WebSocket-соединение (read/write loops)
    internal/hub/             — реестр соединений, presence, обработка кадров
    internal/auth/            — users.json, токен → client_id
    internal/chats/           — chats.json, membership
    internal/config/          — config.json
    internal/buffer/          — msg-буфер (Redis + Noop) и seen-дедуп
    internal/readstore/       — read_hwm (Redis + Noop)
    internal/seq/             — seq-счётчики в памяти
    internal/ratelimit/       — token bucket (pre/post-auth)
    internal/logger/          — verbose-логирование
    internal/media/           — blob'ы на диске: .meta + MemStore, janitor по TTL,
                                аватарки (JPEG, sha256-версии)
    internal/profile/         — имена и аватарки пользователей (profiles.json)
    internal/groups/          — название и аватарка групп (groups.json)
    internal/keystore/        — pre-key bundle'ы клиентов (`/keys`)
    internal/turn/            — встроенный TURN-сервер (pion/turn) для звонков:
                                long-term credentials на Bearer-токене, фильтр
                                peer-адресов, relay-порты из конфига
    internal/testclient/      — headless-клиент для тестов

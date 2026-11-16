# Messenger MVP server

Тонкий WebSocket-relay для кастомного мессенджера (1-1). История — только на клиентах,
сервер хранит транзитный `msg`-буфер (TTL), `read_hwm` (high-water mark прочтения),
`seq`-счётчики и presence.

Полный контракт — в [PROTOCOL.md](PROTOCOL.md), обоснования решений — в [ARCHITECTURE.md](ARCHITECTURE.md).

## Требования

- Go 1.22+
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

    go test ./internal/hub/ -v

12 тестов: auth, presence, online-доставка, ack, read, unknown_chat, rate_limit,
supersede, offline-буфер, дедуп `seen`, `read_hwm`.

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
- `media` — медиа-слой: `root` (каталог blob'ов), `ttl_hours` (TTL по mtime),
  `max_file_size_mb`, `quota_mb` (на пользователя), `rate_per_min`,
  `cleanup_interval_min` (период janitor'а). Redis для медиа **не нужен**:
  владелец, чаты и квота хранятся в `.meta` рядом с файлами и
  восстанавливаются в память при старте (см. ARCHITECTURE.md §8).

`users.json` и `chats.json` — админские статические файлы. В репозиторий не коммитятся
(в `.gitignore`); шаблоны — `users.example.json`, `chats.example.json`.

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
- Не создаёт чаты в рантайме (только админ через `chats.json`).

Подробнее — PROTOCOL.md §12.

## Структура

    cmd/server/main.go        — точка входа, флаг -v, graceful shutdown
    internal/protocol/        — типы кадров, коды ошибок
    internal/conn/            — одно WebSocket-соединение (read/write loops)
    internal/hub/             — реестр соединений, presence, обработка кадров
    internal/auth/            — users.json, токен → client_id
    internal/chats/           — chats.json, membership
    internal/buffer/          — msg-буфер (Redis + Noop) и seen-дедуп
    internal/readstore/       — read_hwm (Redis + Noop)
    internal/seq/             — seq-счётчики в памяти
    internal/ratelimit/       — token bucket (pre/post-auth)
    internal/logger/          — verbose-логирование
    internal/media/           — blob'ы на диске: .meta + MemStore, janitor по TTL
    internal/testclient/      — headless-клиент для тестов

# Установка сервера «Тихий» (tiho-server)

Сервер — самостоятельный компонент: WebSocket-relay для 1:1-чатов и групп
плюс HTTP для медиа, аватарок и pre-key bundle'ов. Бот и клиент в него не
входят и устанавливаются отдельно — сервер работает без них.

## Требования

- Linux x86_64 (amd64), желательно с systemd
- права root (`sudo`)
- Redis 7+ — **опционально**: без него сервер работает в деградации
  (online-доставка работает, offline-очередь недоступна — `buffer_unavailable`)
- свободный TCP-порт (по умолчанию `8080`)
- свободные UDP-порт TURN (по умолчанию `3478`) и диапазон relay-портов
  (`49152–65535`) — для голосовых звонков 1:1; можно отключить
  (`"turn": {"enabled": false}` в `config.json`, тогда звонки только P2P)
- Go на сервере **не нужен** — ставится готовый бинарник

## Быстрая установка

    curl -fLO https://github.com/roman-laptev/tiho-server/releases/download/v1.1.0/install.sh
    chmod +x install.sh
    sudo ./install.sh

Скрипт сам скачает бинарник `tiho-server_1.1.0_linux_amd64` из релиза.
Если бинарник лежит рядом со скриптом (`tiho-server` или
`tiho-server_1.1.0_linux_amd64`), возьмётся он, без скачивания.

Проверить целостность скачанных файлов (по желанию):

    for f in install.sh tiho-server_1.1.0_linux_amd64 SHA256SUMS; do
      curl -fLO "https://github.com/roman-laptev/tiho-server/releases/download/v1.1.0/$f"
    done
    sha256sum -c SHA256SUMS

Что делает `install.sh`:

1. создаёт системного пользователя `tiho` (без shell и home);
2. кладёт бинарник в `/opt/tiho-server/tiho-server`;
3. создаёт каталоги данных `/var/lib/tiho-server/{media,avatars}`;
4. создаёт конфиги в `/etc/tiho-server/` (существующие **не перезаписывает**);
5. пишет и запускает systemd-юнит `tiho-server.service`;
6. проверяет доступность Redis и предупреждает, если его нет.

Итоговые пути:

| Что | Где |
|---|---|
| бинарник | `/opt/tiho-server/tiho-server` |
| конфиг | `/etc/tiho-server/config.json` |
| пользователи | `/etc/tiho-server/users.json` |
| чаты | `/etc/tiho-server/chats.json` |
| медиа | `/var/lib/tiho-server/media` |
| аватарки | `/var/lib/tiho-server/avatars` |
| профили/группы | `/var/lib/tiho-server/profiles.json`, `groups.json` |
| systemd-юнит | `/etc/systemd/system/tiho-server.service` |

## Неинтерактивная установка и параметры

| Переменная | Смысл | По умолчанию |
|---|---|---|
| `TIHO_LISTEN_ADDR` | адрес прослушивания | `:8080` |
| `TIHO_REDIS_ADDR` | адрес Redis | `127.0.0.1:6379` |
| `TIHO_USERS` | пользователи `id:secret,id:secret` | пример из релиза |
| `TIHO_CHATS` | чаты `chat_id=u1,u2;chat_id2=u3` | пример из релиза |
| `TIHO_BIN` | путь к готовому бинарнику | ищется рядом |

Флаг `--no-start` — установить на диск, но не запускать юнит (для контейнеров
и тестов). Пример «молчаливой» установки:

    sudo TIHO_LISTEN_ADDR=:8080 \
         TIHO_REDIS_ADDR=127.0.0.1:6379 \
         TIHO_USERS='alice:alice-pass,bob:bob-pass,DeepSeek:bot-pass' \
         TIHO_CHATS='dm:alice:bob=alice,bob;dm:DeepSeek:alice=DeepSeek,alice;grp:team=alice,bob,DeepSeek' \
         ./install.sh

## Настройка

### users.json

Статический список пользователей: `client_id` (логин) и `secret` (пароль,
он же токен для клиента/бота). Шаблон по умолчанию — из `users.example.json`,
**обязательно смените пароли**:

    [
      {"client_id": "alice", "secret": "alice-secret-change-me"},
      {"client_id": "bob",   "secret": "bob-secret-change-me"}
    ]

Файл доступен только `root:tiho` (права `0640`). После правок:

    sudo systemctl restart tiho-server

### chats.json

Состав чатов задаёт админ: `dm:<a>:<b>` — личный чат, `grp:<имя>` — группа.
Участники должны существовать в `users.json`:

    [
      {"chat_id": "dm:alice:bob", "members": ["alice", "bob"]},
      {"chat_id": "grp:team",     "members": ["alice", "bob"]}
    ]

Название и аватарку группы потом меняют клиенты (хранятся в `groups.json`).
`chats.json` тоже читается при старте — после правок нужен рестарт.

### config.json

Основное:

- `listen_addr` — адрес (`:8080` — все интерфейсы, `127.0.0.1:8080` — только локально);
- `redis_addr` — адрес Redis;
- `users_file`, `chats_file`, `profiles_file`, `groups_file` — пути к файлам;
- `buffer` — лимиты транзитного `msg`-буфера (TTL, размеры);
- `reaction_buffer` — TTL/лимит буфера реакций;
- `rate_limit` — лимиты token bucket (сообщения, ack, read, presence, реакции,
  подключения, размер кадра);
- `turn` — встроенный TURN-сервер для голосовых звонков 1:1: `enabled`
  (по умолчанию `true`), `listen_addr` (`:3478`), `public_ip` (пусто —
  автоопределение; за NAT укажите внешний IP), `relay_port_range`
  (`49152-65535`), `realm` (`tiho.local`), `allow_private_peers` (по умолчанию
  `false` — relay к внутренним сетям запрещён; `true` — только для локальных
  тестов), `urls` (список URL ICE-серверов для `auth_ok.ice_servers`;
  пусто — авто из `public_ip` и порта `listen_addr`: `stun:IP:3478` и
  `turn:IP:3478?transport=udp`);
- `media` — `root` (blob'ы), `avatars_root`, `ttl_hours`, `max_file_size_mb`,
  `quota_mb`, `rate_per_min`, `cleanup_interval_min`.

Полный контракт протокола — в [PROTOCOL.md](PROTOCOL.md), устройство — в
[ARCHITECTURE.md](ARCHITECTURE.md).

### Redis (опционально)

    docker run -d --name redis --restart unless-stopped \
      -p 6379:6379 redis --maxmemory-policy noeviction

Без Redis сервер стартует с сообщением `redis unavailable: ... (degraded mode)`:
доставка онлайн работает, offline-буфер, `read_hwm` и реакции не сохраняются.

### Файрвол (TURN для голосовых звонков)

Встроенный TURN-сервер слушает **UDP-порт 3478** (`turn.listen_addr`) и на
каждый звонок открывает relay-сокет из диапазона `turn.relay_port_range`
(по умолчанию `49152–65535/UDP`). Открыть в файрволе нужно именно UDP:

    sudo ufw allow 3478/udp
    sudo ufw allow 49152:65535/udp

firewalld:

    sudo firewall-cmd --permanent --add-port=3478/udp
    sudo firewall-cmd --permanent --add-port=49152-65535/udp
    sudo firewall-cmd --reload

В облачных security group тоже откройте UDP 3478 и UDP-диапазон relay-портов.
Диапазон можно сузить (например, `50000-50100`) — тогда так же поправьте
`turn.relay_port_range` в `config.json`.

За NAT укажите в `config.json` `turn.public_ip` — внешний IP сервера (клиенты
получат его в ICE-кандидатах relay). Если поле пустое, TURN возьмёт host из
`turn.listen_addr` или первый локальный IPv4 — для сервера с публичным IP
это подходит, за NAT — нет.

Проверка: `ss -lunp | grep 3478` — порт слушается, в логе строка
`turn: listening on 0.0.0.0:3478 (public ..., relay 49152-65535, realm tiho.local)`.

TURN отвечает клиентам и как STUN (`Binding`). В `iceServers` клиент передаёт
`username` = `client_id` и `credential` = его `secret` из `users.json` (тот же
токен, что для WebSocket). URL этих серверов клиенты получают в `auth_ok.ice_servers`
(без credentials): из `turn.urls`, а если список пуст — сервер сам собирает
`stun:IP:3478` и `turn:IP:3478?transport=udp` по `public_ip` и порту
`turn.listen_addr` (в логе старта: `turn: ice servers [...]`). Relay к внутренним сетям (RFC1918, loopback,
link-local, CGNAT) запрещён — защита от использования TURN как прокси во
внутреннюю сеть; для локальных тестов звонков через relay можно включить
`turn.allow_private_peers: true` (в продакшене не нужно). Если TURN не удалось
запустить (порт занят и т.п.), сервер стартует с логом
`turn unavailable: ... (calls degraded)` — звонки остаются возможны только P2P.

## Запуск и управление

    sudo systemctl status tiho-server      # состояние
    sudo systemctl restart tiho-server     # перезапуск (после правки конфигов)
    sudo systemctl stop tiho-server        # остановка
    sudo journalctl -u tiho-server -f      # логи
    sudo journalctl -u tiho-server -n 100  # последние 100 строк

Запуск вручную (например, в контейнере без systemd):

    sudo -u tiho CONFIG=/etc/tiho-server/config.json /opt/tiho-server/tiho-server

## Проверка работы

1. В логе должно быть `listening on :8080` (и `redis unavailable` — если Redis нет).
2. WebSocket отвечает (нужен `wscat`):

       npm i -g wscat
       wscat -c ws://localhost:8080/ws
       > {"type":"auth","proto_version":1,"token":"alice-secret-change-me"}

   Должен прийти `auth_ok`. Второй клиент (`bob`) в другом терминале —
   у первого появится `presence` про `bob:true`.
3. Извне порт должен быть доступен — откройте `8080/tcp` в файрволе
   (ufw/firewalld/облачная security group).
4. В логе должна быть строка `turn: listening on ...` — встроенный TURN
   поднялся (подробности и порты — см. «Файрвол (TURN для голосовых звонков)»).

## Обновление

1. Скачайте `install.sh` (и при желании бинарник) из нового релиза.
2. Запустите `sudo ./install.sh` — бинарник заменится, юнит перезапустится,
   конфиги и данные **не перезаписываются** (существующие `config.json`,
   `users.json`, `chats.json` сохраняются).
3. Проверьте `systemctl status tiho-server` и логи.

## Удаление

    sudo systemctl disable --now tiho-server
    sudo rm -f /etc/systemd/system/tiho-server.service
    sudo systemctl daemon-reload
    sudo rm -rf /opt/tiho-server /etc/tiho-server /var/lib/tiho-server
    sudo userdel tiho

## Troubleshooting

| Симптом | Причина и решение |
|---|---|
| `listen tcp :8080: bind: address already in use` | порт занят: `ss -ltnp \| grep 8080`, поменяйте `listen_addr` в `config.json` или остановите занявший процесс |
| `redis unavailable: ... (degraded mode)` | Redis не запущен/недоступен — это не ошибка, но offline-доставка не работает; поднимите Redis (см. выше) |
| клиент получает `unauthorized` / `auth failed` | токен не совпадает с `secret` в `users.json`; после правки — рестарт |
| `unknown chat` / сообщения не доходят | пары и группы описаны в `chats.json`, участники должны быть в `users.json`; после правки — рестарт |
| медиа не загружаются / 500 | проверьте владельца и права `/var/lib/tiho-server` (`tiho:tiho`, `0750`), место на диске |
| сервер не стартует: `config: ...` | нет или битый `/etc/tiho-server/config.json` — сравните с примером из `config.example.json` в репозитории |
| `protect home`/нет прав на запись | `ReadWritePaths` в юните должен включать `/var/lib/tiho-server` |
| `systemd не обнаружен (контейнер?)` | в контейнере без systemd запустите вручную: `CONFIG=/etc/tiho-server/config.json /opt/tiho-server/tiho-server` |
| кто-то извне не подключается | не открыт порт 8080/tcp в файрволе; проверьте `listen_addr` (не `127.0.0.1`) |
| `turn unavailable: turn: listen :3478: ... address already in use` | UDP-порт 3478 занят: `ss -lunp \| grep 3478`, поменяйте `turn.listen_addr` или отключите TURN (`turn.enabled: false`) — звонки останутся только P2P |
| `turn unavailable: turn: public_ip ... невалидный IP` | опечатка в `turn.public_ip`; исправьте или оставьте поле пустым (автоопределение) |
| звонки идут только в одной сети (P2P), через TURN не соединяются | не открыт UDP 3478 или UDP-диапазон relay-портов в файрволе/security group; или за NAT не задан `turn.public_ip` |

## Опционально: установка бота

Бот «DeepSeek» — независимый компонент в отдельном репозитории:
<https://github.com/roman-laptev/tiho-bot> (инструкция — `INSTALL.md` там).
Серверу бот не нужен. Если планируете его поставить:

1. добавьте в `users.json` пользователя `DeepSeek` со своим паролем-токеном;
2. добавьте чаты с `DeepSeek` в `chats.json` (например `dm:DeepSeek:alice`);
3. перезапустите сервер и установите бота, указав ему тот же токен и адрес
   `ws://<адрес сервера>:8080/ws`.

# PROTOCOL.md — протокол мессенджера

## 0. Область и принципы

- Чаты: 1:1 (`dm:<a>:<b>`) и группы (`grp:<name>`). Состав чата задаёт админ в
  `chats.json`; название и аватарку группы участники меняют кадром `group_update` (§4.11).
- Транспорт: WebSocket поверх TLS (`wss://`), один сокет на клиента.
- Формат кадра: JSON (UTF-8), поле `type` — дискриминатор.
- Идентификаторы: `chat_id` (строка), `client_msg_id` (UUIDv4 от клиента), `seq` (int64, серверный, монотонный в пределах чата, не обязан быть плотным).
- Время: `ts` — Unix epoch в миллисекундах (int64). `server_ts` ставит сервер; `client_ts`/`read_ts` — клиент (для отображения).
- Версионирование: первый кадр несёт `proto_version`.
- Сервер — relay: не хранит историю сообщений, не парсит `payload`, не шифрует.
  Stateful только: `msg`-буфер и `reaction_buffer` (TTL), `read_hwm` (без TTL,
  Redis без AOF), `seq`-счётчики (память), presence (память), профили
  (`profiles.json`), группы (`groups.json`), pre-key bundle'ы (§4.10, Redis +
  память), медиа-blob'ы и аватарки (файлы на диске, §15).

## 1. Состояние на сервере

| Состояние | Ключ / место | TTL | Вытеснение | Persistence (текущее) | Целевое |
|---|---|---|---|---|---|
| users (токены) | users.json | — | — | файл | файл / БД |
| chats (membership) | chats.json | — | — | файл | файл / БД |
| seq чата | память сервера (map[chat_id]int64), инициализация из Redis | — | — | нет (выводится из server_ts) | то же |
| msg-буфер получателя | Redis msg_buffer:{user_id} | 72ч | да (FIFO в коде) | нет | нет |
| seen (дедуп отправителя) | Redis seen:{user_id}:{client_msg_id} | 10 мин | да (TTL) | нет | нет |
| reaction_buffer | Redis reaction_buffer:{recipient} + reaction_buffer_order | 72ч | да (FIFO, 32) | нет | нет |
| read_hwm | Redis read_hwm:{reader}:{chat_id} | нет | нет (noeviction) | нет (known limitation) | SQLite через ReadStore |
| presence | память (map[client_id]conn) | — | — | — | + Redis pub/sub при мультиинстансе |
| профили | profiles.json | — | — | файл | файл / БД |
| группы (title, avatar) | groups.json | — | — | файл | файл / БД |
| pre-key bundle | Redis keys:{client_id} + память (зеркало) | нет | нет | Redis (без TTL) | то же |
| медиа-blob | диск media.root + `.meta`, MemStore (зеркало) | 72ч (mtime) | janitor | файлы | то же |
| аватарки | диск media.avatars_root | нет | — | файлы | то же |

Инварианты:
- seq генерируется в памяти сервера как max(server_ts_ms, last_seq + 1) для чата. Монотонен в пределах жизни процесса. При старте сервера инициализируется из max(read_hwm.up_to, max_seq_в_msg_buffer) по чату; если пусто — 0. Плотность не гарантируется.
- read_hwm не имеет TTL и не вытесняется msg-буфером: отдельные ключи, maxmemory-policy noeviction, лимиты буфера — в коде. Обновляется через max.
- msg-буфер ограничен: 72ч, 5 MB, MaxMsgs из конфига (пример: 128) на получателя; при переполнении FIFO-вытеснение старейших, новое принимается.
- read_hwm — одно число (плюс read_ts) на пару (reader, chat).

Известные ограничения:
1. Рестарт Redis теряет msg-буфер, reaction_buffer, seen, read_hwm и pre-key bundle'ы. При этом seq продолжает расти (из server_ts), коллизий с локальной историей клиентов нет; bundle'ы клиенты переопубликуют при следующем коннекте (и по `key_request`).
2. Потеря read_hwm частично самовосстанавливается: при следующем read от читателя (в т.ч. при открытии чата) статус обновится. До этого ✓✓ на старых сообщениях могут отсутствовать — приемлемо.
3. Рестарт сервера (не Redis) не теряет msg-буфер и read_hwm; seq восстанавливается из Redis.

Точка расширения: read_hwm за интерфейсом ReadStore (сейчас — Redis-реализация; целевое — SQLite/Redis+AOF без изменения протокола).

## 2. Аутентификация

Токен выдаётся админом офлайн (users.json: client_id + secret). Клиент хранит в secure storage.

### 2.1. Клиент → сервер (первый кадр)

{"type":"auth","proto_version":1,"token":"<secret>"}

### 2.2. Сервер → клиент, успех

{
  "type":"auth_ok",
  "client_id":"alice",
  "proto_version":1,
  "server_ts":1698765432100,
  "chats":[
    {
      "chat_id":"dm:alice:bob",
      "members":["alice","bob"],
      "last_seq":42,
      "presence":{"bob":true}
    }
  ],
  "read_hwm":[
    {"chat_id":"dm:alice:bob","reader":"bob","up_to":40,"read_ts":1698765400000}
  ]
}

- chats — статический список чатов клиента из chats.json, с текущим last_seq и presence участников на момент входа.
- read_hwm — снимок статусов прочтения для сообщений данного клиента (reader — другой участник, chat_id — общий). Клиент применяет ✓✓ к своим сообщениям с seq ≤ up_to, только к ack-нутым (см. §6.3).
- read_hwm может быть пустым/частичным после рестарта Redis — норма.

### 2.3. Сервер → клиент, ошибка

{"type":"auth_err","reason":"invalid_token"}

reason: invalid_token, proto_version_unsupported. После auth_err — закрытие сокета 4401.

### 2.4. Правила

- До auth_ok прочие кадры игнорируются; таймаут на auth — 10 сек (закрытие 4408).
- Дубли сессий: новое соединение с тем же client_id вытесняет старое (старое закрывается 4409). Мультиустройство не поддерживается.

## 3. Presence

Производная от активных сокетов. Хранилища нет (map в памяти).

### 3.1. Broadcast при смене статуса (сервер → все аутентифицированные, у кого есть общий чат)

{"type":"presence","client_id":"bob","online":false,"ts":1698765432100,"last_seen":1698765432100}

- online:true — при успешном auth_ok; online:false — при закрытии сокета.
- `ts` — момент события; `last_seen` — время последней активности пользователя (мс, Unix epoch), 0 — неизвестно.
- `last_seen` обновляется при входе, выходе и на каждый `pong` (раз в 30 сек). Хранится только в памяти сервера: после рестарта все «не в сети».
- Best effort: статус может устареть между событиями.

### 3.2. Запрос статуса по требованию

// клиент → сервер
{"type":"presence_query","client_id":"bob"}

// сервер → клиент (тот же формат, что broadcast)
{"type":"presence","client_id":"bob","online":true,"ts":1698765432100,"last_seen":1698765432100}

- `last_seen` в ответе — время последней активности из памяти сервера (может быть старым, если пользователь давно оффлайн). Клиент использует его для строки «был(а) X назад».

## 4. Сообщения

### 4.1. Клиент A → сервер

{
  "type":"msg",
  "chat_id":"dm:alice:bob",
  "client_msg_id":"<uuidv4>",
  "enc":"none",
  "payload":"hello",
  "client_ts":1698765432000,
  "reply_to":{"seq":41,"from":"bob","preview":"..."},     // опционально, §4.6
  "forwarded_from":{"chat_id":"dm:alice:bob","from":"bob","seq":40},  // опционально, §4.7
  "media":{"blob_id":"<sha256>","key":"<base64>","nonce":"<base64>","size":123456,"mime":"image/jpeg"}  // опционально, §15
}

- from берётся из auth-сессии, не из кадра.
- client_msg_id — UUIDv4, генерирует клиент. Дедупликация при реконнекте.
- enc — режим шифрования payload: "signal" (E2E libsignal, §4.10), "skdm" (служебный Sender Key Distribution Message для групп) или "none" (plaintext). "aesgcm-v1" принимается как legacy-совместимость. Сервер payload не расшифровывает.
- payload — строка. Лимит MAX_MSG_BYTES = 16 KB.
- chat_id должен существовать и содержать отправителя — иначе unknown_chat / not_a_member.
- reply_to / forwarded_from / media — опциональные, сервер не валидирует (пробрасывает).

### 4.2. Сервер: обработка

1. Валидация: chat_id существует, отправитель в members, payload ≤ лимита, enc известен.
2. Дедуп: если seen:{from}:{client_msg_id} есть → идемпотентный msg_result с тем же seq И теми же recipients (исходные статусы сохраняются в seen, не пересчитываются по текущему presence), в буфер не кладём.
3. seq = next_seq(chat_id) — max(server_ts_ms, last_seq+1), обновляет last_seq в памяти.
4. Для каждого получателя (members кроме from):
   - online → пишем msg в сокет, статус delivered;
   - offline → LPUSH msg_buffer:{recipient} с проверкой лимитов (FIFO), статус queued.
5. Отправителю — msg_result (§4.3).
6. SET seen:{from}:{client_msg_id} <seq> EX 600.

### 4.3. Сервер → отправителю A

{
  "type":"msg_result",
  "chat_id":"dm:alice:bob",
  "client_msg_id":"<uuidv4>",
  "seq":42,
  "server_ts":1698765432050,
  "recipients":[
    {"client_id":"bob","status":"delivered"}
  ]
}

status: delivered | queued | error (с code).
delivered = «ушло в TCP-сокет», не «обработано». Реальное подтверждение — ack (§5).

### 4.4. Сервер → получателю B (online)

{
  "type":"msg",
  "chat_id":"dm:alice:bob",
  "seq":42,
  "from":"alice",
  "client_msg_id":"<uuidv4>",
  "enc":"none",
  "payload":"hello",
  "client_ts":1698765432000,
  "server_ts":1698765432050,
  "reply_to":{...},        // если было
  "forwarded_from":{...}   // если было
}

### 4.5. Отмена недоставленного сообщения (msg_cancel)

Отправитель может отменить сообщение, которое ещё не ушло ни одному получателю. Отмена — это только «выдернуть из буфера сервера». Отправитель НЕ управляет данными, которые получатель уже получил.

Клиент A → сервер:
```json
{"type":"msg_cancel","chat_id":"dm:alice:bob","client_msg_id":"<uuid>"}
```

Сервер → отправителю A:
```json
{"type":"msg_cancel_result","chat_id":"dm:alice:bob","client_msg_id":"<uuid>",
 "status":"cancelled"}
```

Статусы:
| status | Значение | Что делает сервер |
|---|---|---|
| cancelled | ни одному получателю msg не ушёл | удаляет сообщение из буфера всех получателей; повторный msg с тем же client_msg_id не воскресит его |
| already_delivered | хотя бы одному получателю msg уже ушёл | ничего не чистит; сообщение остаётся у получателей |
| not_found | такого client_msg_id сервер не принимал | ничего не делает |

Правила:
1. Идемпотентность: повторный msg_cancel на уже отменённое сообщение возвращает cancelled.
2. Кадров получателям нет: если сообщение им не ушло — его просто нет в буфере; если ушло — оно остаётся.
3. Клиент удаляет сообщение локально только после status=cancelled (или not_found). При already_delivered сообщение остаётся у отправителя.
4. Если WS недоступен, сообщение на сервер не попадало — клиент удаляет его локально без msg_cancel.
5. Медиа-blob при отмене не удаляется: он мог быть отправлен в другой чат; чистка — по TTL janitor'ом.

### 4.5.1. Доставка буфера при реконнекте B

После auth_ok сервер сразу вычитывает msg_buffer:{B} и шлёт все msg в порядке seq (по возрастанию), затем новые. Клиент шлёт ack на каждое.

### 4.6. Reply (ответ на сообщение)

msg может содержать опциональное поле reply_to:

{"type":"msg", ..., "reply_to":{"seq":42,"from":"bob","preview":"текст..."}}

- seq — seq исходного сообщения (в том же чате).
- from — автор исходного.
- preview — plaintext-превью (до 60 символов + "...").
- Сервер не валидирует reply_to (не проверяет, существует ли seq) — просто пробрасывает в MsgOutFrame.
- Клиент решает, отображать ли (если исходное есть локально — показать, иначе — "Сообщение удалено").
- Reply на reply разрешён (seq = reply-сообщение), UI показывает один уровень (без цепочки).
- При E2E (enc:"signal") reply_to передаётся отдельным полем кадра, как и при
  enc:"none": сервер его не парсит и пробрасывает. `preview` — plaintext-превью,
  поэтому клиент не должен класть в него конфиденциальный текст (историческое
  решение, известное ограничение E2E-модели).

### 4.7. Forward (пересылка сообщения)

msg может содержать опциональное поле forwarded_from:

{"type":"msg", ..., "payload":"текст", "forwarded_from":{"chat_id":"dm:alice:bob","from":"bob","seq":42}}

- chat_id — исходный чат.
- from — автор исходного сообщения.
- seq — seq исходного (в исходном чате).
- Сервер не валидирует forwarded_from (не проверяет, существует ли чат/seq) — просто пробрасывает в MsgOutFrame.
- Клиент отображает блок «Переслано из <from>» над текстом (без тапа).
- Forward reply-сообщения: reply_to НЕ переносится (forward — независимое).
- Forward forward: forwarded_from = исходное (один уровень, без цепочки).
- При E2E (enc:"signal") forwarded_from передаётся отдельным полем кадра; сервер
  пробрасывает его как есть (сервер не видит текст, но видит метаданные ссылки).

### 4.8. Reaction (реакция на сообщение)

Одна реакция на пользователя на сообщение (Telegram-стиль). Реакция — это
состояние (не событие), поэтому хранится в буфере получателя с перезаписью
(не LPUSH), и при реконнекте отдаётся отдельными кадрами `reaction`
(не в auth_ok).

#### 4.8.1. Клиент → сервер

{"type":"reaction","chat_id":"dm:alice:bob","seq":42,"emoji":"👍"}
{"type":"reaction","chat_id":"dm:alice:bob","seq":42,"emoji":null}   // убрать

- from берётся из auth-сессии, не из кадра.
- emoji — строка (эмодзи) или null (убрать).
- Валидация: chat_id существует, отправитель в members, seq > 0,
  emoji ≤ 16 символов (или null).
- Rate limit: 2/сек, burst 4.

#### 4.8.2. Сервер → получателям (broadcast, online)

{"type":"reaction","chat_id":"dm:alice:bob","seq":42,"from":"alice","emoji":"👍","server_ts":...}
{"type":"reaction","chat_id":"dm:alice:bob","seq":42,"from":"alice","emoji":null,"server_ts":...}

- Шлётся всем участникам чата (кроме отправителя), кто online.
- Если получатель offline — реакция кладётся в reaction_buffer получателя
  (перезапись, TTL 72ч, MaxMsgs 32, FIFO).

#### 4.8.3. Хранение (reaction_buffer)

Ключ: reaction_buffer:{recipient} — hash, поле = "{chat_id}:{seq}:{user_id}",
значение = emoji (строка) или "" (убрано).
Порядок: reaction_buffer_order:{recipient} — sorted set, score = server_ts.
TTL: 72ч (EXPIRE на оба ключа при каждом HSET).
MaxMsgs: 32 на получателя (FIFO-вытеснение старейших при переполнении).

«Убрать» (emoji:null) → HSET значения "" (явное состояние «убрано»),
при drain → кадр reaction с emoji:null → клиент удаляет из Drift.
Если после «убрать» снова поставить → перезапись "" → emoji.

#### 4.8.4. Drain при реконнекте

После auth_ok сервер вычитывает:
1. msg_buffer:{B} — все msg (в порядке seq), клиент шлёт ack.
2. reaction_buffer:{B} — все reaction (в порядке server_ts), клиент применяет.

Порядок важен: сначала msg (клиент загрузил сообщения), потом reaction
(клиент применяет реакции к уже загруженным).

После drain — реакция удаляется из reaction_buffer (HDEL + ZREM).
Клиент дедуплицирует по (chat_id, seq, user_id) — upsert.

#### 4.8.5. Auth_ok

auth_ok НЕ содержит reactions (A' — drain, не снимок).

#### 4.8.6. Ошибки

unknown_chat, not_a_member, bad_request (seq <= 0, emoji > 16),
rate_limited.

#### 4.8.7. Edge cases

1. Реакция на сообщение, которого у получателя нет (не доставлено) —
   клиент сохраняет реакцию, применит, когда сообщение появится (или
   проигнорирует, если сообщение потеряно).
2. Убрать реакцию, которой нет — HSET "" (идемпотентно), broadcast.
3. Реакция на своё сообщение — разрешено.
4. clearChatMessages (клиент) — удаляет Reactions для чата. Сервер
   (reaction_buffer) не трогает (как read_hwm).
5. Реакция от пользователя, который не в чате — not_a_member.
6. Реакция offline-получателю — в reaction_buffer (TTL 72ч, MaxMsgs 32).
   Если получатель offline > 72ч — реакция потеряна (known limitation).

### 4.9. Профиль (display_name)

Профиль — отображаемое имя и версия аватарки. Источник истины — файл
`profiles.json` на сервере (Redis не участвует: профили переживают потерю
Redis). Аватарка — отдельный шаг (media), здесь только версия.

#### 4.9.1. Клиент → сервер

```json
{"type":"profile_update","display_name":"Алиса"}
```

- client_id берётся из auth-сессии, не из кадра.
- Валидация: trim пробелов, 1–32 руны, без управляющих символов.
- Rate limit: 5/мин, burst 5.

#### 4.9.2. Сервер → отправителю

```json
{"type":"profile_update_result","display_name":"Алиса","status":"ok"}
{"type":"profile_update_result","display_name":"","status":"invalid_name"}
```

| status | Значение |
|---|---|
| ok | имя сохранено; display_name — нормализованное (после trim) |
| invalid_name | имя пустое / длиннее 32 рун / содержит управляющие символы |

#### 4.9.3. Сервер → участникам общих чатов (broadcast)

```json
{"type":"profile","client_id":"alice","display_name":"Алиса","avatar_version":"<sha256hex>"}
```

- Шлётся всем участникам всех чатов пользователя (дедуп), включая его самого.
- При invalid_name кадр `profile` не рассылается.

#### 4.9.4. auth_ok.profiles

auth_ok содержит профили участников чатов клиента (дедуп, без самого клиента):

```json
{"type":"auth_ok", ..., "profiles":[
  {"client_id":"bob","display_name":"Боб","avatar_version":"","last_seen":1698765432100}
]}
```

- `last_seen` — время последней активности (мс, Unix epoch), 0 — неизвестно.
  Хранится в памяти сервера (см. §3.1); после рестарта сервера — 0.

#### 4.9.5. Правила

1. Если профиля нет — display_name пустой; клиент показывает client_id.
2. Профиль не буферизуется: offline-участник получит актуальные профили
   в auth_ok.profiles при следующем подключении.
3. Смена имени идемпотентна: повторный profile_update с тем же именем → ok.
4. Ошибки: bad_request (невалидный JSON), rate_limited.

#### 4.9.6. Аватарка (HTTP `PUT /avatar`)

Аватарка загружается отдельным HTTP-запросом (не через WebSocket):

```
PUT /avatar
Authorization: Bearer <token>
Content-Type: image/jpeg

<сырые байты JPEG>
```

- Тело — сырые байты JPEG (не multipart).
- Требования: размер ≤ 256 KB, формат JPEG, изображение квадратное
  (width == height). Клиент сам сжимает и кропает до 512×512.
- Rate limit: 3/мин, burst 3 (на пользователя).

Ответ 200:

```json
{"avatar_version":"<sha256hex>"}
```

| Код | Значение |
|---|---|
| 200 | аватарка сохранена; avatar_version — sha256 содержимого |
| 400 | не JPEG или не квадрат |
| 401 | нет/неверный токен |
| 413 | больше 256 KB |
| 429 | превышен лимит загрузок |
| 503 | хранилище аватарок недоступно |

После успешной загрузки сервер сохраняет `avatar_version` в профиль и
рассылает кадр `profile` (§4.9.3) всем участникам чатов пользователя.
Аватарки хранятся в отдельном каталоге (`media.avatars_root`) и НЕ удаляются
по TTL. При старте сервер обнуляет `avatar_version` профилей, для которых
файла аватарки нет на диске.

Аватарка группы — тот же эндпоинт с query-параметром:

```
PUT /avatar?chat_id=grp:team
Authorization: Bearer <token>
Content-Type: image/jpeg
```

- Требования к телу те же (JPEG, квадрат, ≤ 256 KB).
- Чат должен существовать, быть группой (`grp:` или >2 участников), а
  запрашивающий — её участником; иначе 403 (или 400 `not a group`).
- Rate limit: 5/мин (тот же, что `group_update`); 429 при превышении.
- После сохранения сервер пишет `avatar_version` в `groups.json` и рассылает
  кадр `group` (§4.11.4) всем участникам.

### 4.10. E2E-ключи (Signal, pre-key bundle)

Публикация и получение pre-key bundle'ов для E2E-шифрования (Signal Protocol).
Сервер хранит bundle как непрозрачный JSON (не парсит, не расшифровывает).
Источник истины — Redis (без TTL); память — зеркало. Без Redis bundle'ы
живут только в памяти процесса.

#### 4.10.1. Публикация (HTTP `POST /keys`)

```
POST /keys
Authorization: Bearer <token>
Content-Type: application/json

<pre-key bundle: JSON, ≤ 64 KB>
```

- Тело — произвольный JSON (структура bundle'а — на клиенте, Signal).
- client_id берётся из токена, не из тела.
- Rate limit: 10/мин, burst 10 (на пользователя).
- Повторная публикация перезаписывает предыдущий bundle.

| Код | Значение |
|---|---|
| 200 | bundle сохранён |
| 400 | пустое тело |
| 401 | нет/неверный токен |
| 429 | превышен лимит публикаций |
| 500 | ошибка хранилища |

#### 4.10.2. Получение (HTTP `GET /keys/{user_id}`)

```
GET /keys/bob
Authorization: Bearer <token>
```

- Возвращает сохранённый bundle (JSON) с кодом 200.
- 404 — у пользователя нет опубликованного bundle (клиент шлёт `key_request`).
- 401 — нет/неверный токен.

#### 4.10.3. Запрос переопубликации (WS `key_request`)

Если bundle собеседника отсутствует (404) или устарел, клиент просит его
переопубликовать:

```json
// клиент → сервер
{"type":"key_request","to":"bob"}

// сервер → адресату (bob), если он online
{"type":"key_request","from":"alice"}
```

- Доставляется только если отправитель и адресат состоят в общем чате
  (защита от спама); иначе молча игнорируется.
- Если адресат offline — запрос не буферизуется: он опубликует bundle при
  следующем коннекте, а отправитель повторит запрос.
- Rate limit: как `presence_query` (2/сек, burst 5).

#### 4.10.4. Правила

1. Клиент публикует свой bundle при старте/первом коннекте (после auth_ok).
2. Перед отправкой E2E-сообщения клиент получает bundle собеседника
   (`GET /keys/{id}`); при 404 — шлёт `key_request` и повторяет позже.
3. Сообщения с `enc:"signal"` сервер пробрасывает как обычные (payload —
   непрозрачная строка, лимит 16 KB).

### 4.11. Группы (название и аватарка)

Группа — чат с `chat_id` вида `grp:<name>` (критерий в коде: префикс `grp:`
или >2 участников). Состав задаёт админ в `chats.json`:

```json
{"chat_id": "grp:team", "members": ["alice", "bob", "DeepSeek", "carol"]}
```

Название и версия аватарки группы хранятся в `groups.json` на сервере (Redis
не участвует). Сообщения в группе — обычный fan-out по members (§4.2): seq
общий на чат, отправитель один из участников.

#### 4.11.1. auth_ok.chats для группы

У групп заполнены `title` и `avatar_version`, у 1:1 — пустые:

```json
{"chat_id":"grp:team","members":["alice","bob"],"last_seq":17,
 "presence":{"alice":true,"bob":false},
 "title":"Команда","avatar_version":"<sha256hex>"}
```

Если `title` пустой — клиент показывает `chat_id`.

#### 4.11.2. Клиент → сервер

```json
{"type":"group_update","chat_id":"grp:team","title":"Команда"}
{"type":"group_update","chat_id":"grp:team","avatar_version":"<sha256hex>"}
```

- Менять может любой участник группы (ролей нет).
- Пустое/отсутствующее поле означает «не менять»; можно передать оба поля.
- `title`: trim, 1–32 руны, без управляющих символов (та же валидация, что
  `display_name` в §4.9.1).
- `avatar_version` — sha256 файла, загруженного через `PUT /avatar?chat_id=...`
  (§4.9.6); сервер версию не проверяет, только сохраняет.
- Rate limit: 5/мин, burst 5 (как `profile_update`).

#### 4.11.3. Сервер → отправителю

```json
{"type":"group_update_result","chat_id":"grp:team","title":"Команда",
 "avatar_version":"<sha256hex>","status":"ok"}
```

| status | Значение |
|---|---|
| ok | изменения сохранены; в кадре — актуальные title/avatar_version |
| invalid_name | title пустой / длиннее 32 рун / с управляющими символами |
| not_member | чат не существует или отправитель не в members |
| not_group | чат не является группой (1:1) |

#### 4.11.4. Сервер → участникам группы (broadcast)

```json
{"type":"group","chat_id":"grp:team","title":"Команда","avatar_version":"<sha256hex>"}
```

- Шлётся всем участникам группы, включая автора изменения, при `status:"ok"`.
- Offline-участники кадр не получают: актуальные title/avatar_version придут
  в `auth_ok.chats` при следующем подключении (кадр не буферизуется).
- При смене аватарки через HTTP сервер сам рассылает этот же кадр (§4.9.6).

## 5. Подтверждения (ACK)

### 5.1. B → сервер (после локального сохранения msg)

{"type":"ack","chat_id":"dm:alice:bob","seq":42}

### 5.2. Сервер

1. Удаляет сообщение из msg_buffer:{B} (если было).
2. Ретранслирует отправителю A:

{"type":"ack","chat_id":"dm:alice:bob","seq":42,"from":"bob","server_ts":...}

- Идемпотентен: повторный ack — не ошибка, ретранслируется A.
- At-least-once: если B упал до ack, при реконнекте msg придёт снова; B дедуплицирует по (chat_id, seq).

## 6. Read receipts

### 6.1. B → сервер

{"type":"read","chat_id":"dm:alice:bob","up_to":40,"read_ts":1698765440000}

- up_to — «прочитал сообщения этого чата с seq ≤ up_to, которые у меня есть».
- Кумулятивно: B всегда шлёт up_to = max(прочитанных seq). Последний read покрывает предыдущие.
- read_ts — клиентское время (для отображения).
- Клиент SHOULD отправлять read при открытии чата, даже если новых сообщений нет (идемпотентно, up_to = текущий локальный max). Это ускоряет восстановление read_hwm после потери (рестарт Redis) и синхронизирует статус.

### 6.2. Сервер

1. Валидация: chat_id существует, B в members, up_to > 0.
2. new = max(read_hwm:{B}:{chat_id}, up_to).
3. Если new > old:
   - обновляет read_hwm:{B}:{chat_id} = {up_to: new, read_ts} (без TTL, без вытеснения);
   - если автор(ы) online → шлёт им read (§6.4);
   - если offline → ничего не кладёт в msg-буфер; автор получит снимок read_hwm при auth.
4. Отвечает B:

{"type":"read_result","chat_id":"...","up_to":40,"status":"stored"}

status: delivered (хотя бы один автор online, ретранслировано) | stored (все offline, сохранено в read_hwm) | degraded (read_hwm недоступен — Redis недоступен; отметка НЕ сохранена, клиент не должен ставить ✓✓).

- Если new == old — идемпотентный read_result, без ретрансляции.

### 6.3. Как автор A применяет ✓✓

A ставит ✓✓ на своё сообщение seq, только если оба условия:
1. получен ack от B на это seq;
2. seq ≤ read_hwm[chat_id][B].up_to (из auth_ok или кадра read).

Если read пришёл раньше ack — A запоминает up_to и применяет ✓✓ при получении ack. Состояние клиента A, не сервера.

### 6.4. Сервер → автору A (online)

{
  "type":"read",
  "chat_id":"dm:alice:bob",
  "from":"bob",
  "up_to":40,
  "read_ts":1698765440000,
  "server_ts":1698765440050
}

## 7. Keep-alive

// сервер → клиент каждые 30 сек
{"type":"ping","ts":...}

// клиент → сервер
{"type":"pong","ts":...}

- Нет pong за 60 сек → сервер закрывает сокет (и рассылает presence:false).
- Клиент: нет ping за 90 сек → реконнект (экспоненциальный бэкофф 1s→30s + jitter).

WebSocket-ping (opcode 0x9) — на усмотрение библиотеки; app-level ping обязателен.

## 8. Ошибки

{"type":"error","code":"buffer_full","ref":{"chat_id":"...","client_msg_id":"..."},"message":"..."}

ref — опциональный объект с идентификаторами запроса/сообщения.

| code | когда |
|---|---|
| invalid_token | неверный токен (в auth_err) |
| proto_version_unsupported | версия не поддерживается |
| unknown_chat | chat_id не существует |
| not_a_member | отправитель не в members |
| buffer_full | буфер получателя переполнен (для msg — отклоняем новое) |
| msg_too_large | payload > 16 KB |
| bad_request | невалидный JSON / нет полей / up_to <= 0 |
| rate_limited | слишком много кадров (опционально) |

При error на msg отправитель помечает сообщение как неотправленное и решает, повторять ли (с тем же client_msg_id — дедуп защитит).

## 9. Коды закрытия WebSocket

| код | смысл |
|---|---|
| 1000 | нормальное закрытие |
| 1001 | сервер уходит (shutdown) |
| 1013 | сервер перегружен (лимит соединений), попробуйте позже |
| 4008 | rate limit: клиент не должен автоматически реконнектиться |
| 4401 | auth failed (после auth_err) |
| 4408 | auth timeout |
| 4409 | вытеснен новым соединением |
| 4500 | внутренняя ошибка сервера |

## 10. Сводка кадров

Клиент → сервер: auth, msg, msg_cancel, ack, read, reaction, presence_query, profile_update, group_update, key_request, pong
Сервер → клиент: auth_ok / auth_err, presence, msg, msg_result, msg_cancel_result, ack, read, read_result, reaction, profile, profile_update_result, group, group_update_result, key_request, ping, error

## 11. Edge cases

1. Дедуп на клиенте B. At-least-once из буфера → дубли. Ключ (chat_id, seq) уникален в локальной БД; дубль → молча ack, не показывать/не сохранять повторно.
2. Порядок. В пределах соединения — по seq возрастанию. Между сессиями — по seq. Часы клиентов не используются для сортировки. seq не плотный — клиент не полагается на плотность.
3. Реконнект отправителя A. A повторяет msg с тем же client_msg_id. Сервер по seen отвечает идемпотентным msg_result с тем же seq, в буфер не дублирует.
4. Реконнект получателя B. Сервер вычитывает msg_buffer:{B} по возрастанию seq; read_hwm-снимок был в auth_ok. B дедуплицирует по (chat_id, seq).
5. Вытеснение сессии. Новое соединение с тем же client_id → старое 4409. Мультиустройство не поддерживается.
6. from не в чате. not_a_member. chat_id неизвестен — unknown_chat.
7. read на несуществующий seq. Сервер не проверяет существование сообщений. A применяет ✓✓ только к своим сообщениям с seq ≤ up_to, которые есть локально и ack-нуты.
8. read с up_to ≤ текущего hwm. max не меняется, идемпотентный read_result, без ретрансляции.
9. Дыры в seq у B (сообщение потеряно из-за TTL буфера). B не шлёт ack на пропущенное → A не ставит ✓✓ на него, даже если read up_to его покрывает. Ложного прочтения нет.
10. read пришёл раньше ack. A запоминает up_to и применяет ✓✓ при получении ack. Состояние клиента A.
11. Graceful shutdown. Сервер закрывает сокеты 1001; клиенты реконнектятся. msg-буфер и read_hwm в Redis переживают рестарт сервера; seq восстанавливается из Redis при старте.
12. read для offline-автора. Не буферизуется кадром; живёт в read_hwm, отдаётся в auth_ok при подключении автора.
13. Переполнение msg-буфера. FIFO-вытеснение старейших в коде; новое принимается. read_hwm не затрагивается (отдельные ключи, noeviction).
14. enc неизвестен. bad_request; допустимы none, signal, skdm (aesgcm-v1 — legacy-совместимость).
15. Рестарт Redis. msg-буфер, seen, read_hwm теряются. seq продолжает расти из server_ts — коллизий с локальной историей нет. read_hwm восстанавливается при следующем read (в т.ч. при открытии чата, §6.1). Старые ✓✓ до этого момента могут отсутствовать — known limitation.
16. Рестарт сервера (Redis жив). seq инициализируется из max(read_hwm.up_to, max_seq_в_msg_buffer) по чату; msg-буфер и read_hwm сохранены. Потерь нет.
17. seq не плотный. Клиент не должен вычислять «следующий seq» или полагаться на seq+1. Только сравнение ≤/>.
18. reply_to / forwarded_from — опциональные поля msg. Сервер не валидирует. Клиент отображает, если данные есть. Reply на reply / forward forward — один уровень (без цепочки).

## 12. Что НЕ делает сервер

- Не хранит историю сообщений (только транзитный msg-буфер с TTL).
- Не парсит и не расшифровывает payload (только размер и enc).
- Не сортирует сообщения для клиента (отдаёт в порядке seq; клиент сортирует по seq).
- Не хранит «какие сообщения прочитаны» — только read_hwm (одно число на пару (reader, chat)).
- Не хранит membership в рантайме (статический chats.json).
- Не создаёт чаты в рантайме (состав чатов — админ в chats.json; название и аватарку группы участники меняют кадром `group_update`).
- Не поддерживает мультиустройство (одно соединение на client_id).
- Не буферизует read как кадры (только read_hwm).
- Не персистит read_hwm (Redis без AOF; known limitation).
- Не валидирует reply_to / forwarded_from (пробрасывает).

## 13. Текущие границы и точки расширения

| Возможность | Сейчас | Дальше |
|---|---|---|
| Группы | да: чаты `grp:*`, fan-out по members, название/аватарка (§4.11) | агрегированный read «все прочитали», роли |
| Создание чатов/инвайты | нет (статический chats.json) | рантайм-membership, права |
| E2E-шифрование | да: `enc:"signal"`/`"skdm"`, libsignal (PQXDH + Double Ratchet, Sender Keys), §4.10 | верификация ключей (fingerprint/QR) |
| Профили/аватарки | да (§4.9) | — |
| Форматирование текста | нет (plaintext) | entities внутри payload (§16) |
| Медиа | да: E2E-blob на сервере, HTTP upload/download, AES-256-GCM (§15) | — |
| Reply / Forward | да (§4.6, §4.7) | — |
| Persistence read_hwm | Redis без AOF | ReadStore → SQLite/Redis+AOF |
| Persistence seq | память + инициализация из Redis | то же (из server_ts) |
| Rate limiting | в памяти сервера | при мультиинстансе — Redis/Lua |
| Мультиустройство | нет | несколько соединений на client_id, sync |
| Push | нет | FCM/APNs |

## 14. Rate limiting

Принципы: состояние в памяти сервера (map[client_id]*TokenBucket, sync.Map). Не зависит от Redis. Pre-auth — по IP (TCP remote address, не X-Forwarded-For без доверенного прокси). Post-auth — по client_id. Алгоритм: token bucket.

Pre-auth (по IP):
| Лимит | Значение | Поведение при превышении |
|---|---|---|
| Коннекты | 20 / мин, burst 5 | Отказ на upgrade (429) или закрытие сразу после открытия |
| Одновременные неаутентифицированные сокеты | 5 | Закрытие нового с 4408 |
| Таймаут на auth | 10 сек | Закрытие 4408 |

Post-auth (по client_id):
| Действие | Rate | Burst | При превышении |
|---|---|---|---|
| msg | 10 / сек | 20 | error rate_limited, не fan-out; при 10 подряд — закрытие 4008 |
| msg_cancel | 10 / сек | 20 | error rate_limited |
| ack | 20 / сек | 50 | Лишние ack игнорируются (не закрываем — идемпотентны, нужны для буфера) |
| read | 5 / сек | 10 | error rate_limited |
| reaction | 2 / сек | 4 | error rate_limited |
| presence_query | 2 / сек | 5 | error rate_limited |
| profile_update | 5 / мин | 5 | error rate_limited |
| group_update | 5 / мин | 5 | error rate_limited |
| media_upload (POST /media) | 8 / мин | 8 | HTTP 429 |
| avatar_upload (PUT /avatar) | 3 / мин | 3 | HTTP 429 |
| keys_put (POST /keys) | 10 / мин | 10 | HTTP 429 |
| key_request | 2 / сек | 5 | error rate_limited |

Глобальные:
| Лимит | Значение | При превышении |
|---|---|---|
| Всего соединений | 1024 | Отказ новым (1013 / 4500) |
| Размер любого JSON-кадра | 128 KB | Закрытие 1009 (message too big) |
| Суммарный объём msg_buffer | 500 MB | error buffer_full_global для offline; online работают |
| Размер payload | 16 KB | msg_too_large |

Формат error rate_limited:
{"type":"error","code":"rate_limited","ref":{...},"retry_after_ms":1200,"message":"..."}

retry_after_ms — опционально, подсказка клиенту. Клиент делает экспоненциальный backoff, не повторяет немедленно.
Non-transient: 4008 — клиент не должен автоматически реконнектиться.

## 15. Media (E2E-blob'ы, HTTP)

Медиа передаётся отдельным HTTP-слоем (не через WebSocket). Клиент шифрует
файл симметрично (AES-256-GCM), загружает шифротекст на сервер, а ключ и
nonce передаёт получателю внутри E2E-сообщения. Сервер видит только
шифротекст и метаданные; контент и ключи ему недоступны. Offline-доставка
работает: B скачивает blob при открытии чата.

### 15.1. Эндпоинты

| Метод | Путь | Назначение |
|---|---|---|
| POST | `/media?sha256=<hex>&blob_sha256=<hex>` | upload шифротекста (сырое тело запроса) |
| GET | `/media/{sha256}` | download шифротекста |
| HEAD | `/media/{sha256}` | проверка наличия, без тела |
| POST | `/media/{sha256}/touch` | продлить TTL (только владелец) |

- Auth: `Authorization: Bearer <token>` на всех эндпоинтах.
- `sha256` — sha256 ОРИГИНАЛА файла, он же `blob_id` (ключ дедупа).
- `blob_sha256` — sha256 тела (шифротекста); сервер сверяет его до записи на
  диск и отвергает повреждённое тело (400).
- Download: доступен владельцу blob'а и участникам чата, к которому blob
  привязан (привязка хранится в `.meta`); иначе 403. Скачивание продлевает
  TTL («кто читает — тот и продлевает»).
- Дедуп: повторная загрузка того же `sha256` с тем же `blob_sha256` → 200 с
  `"dedup":true`, файл не перезаписывается; другой шифротекст → 409.
- Лимиты (config, §14): файл ≤ 64 MB, квота 128 MB на пользователя,
  8 загрузок/мин, TTL 72ч. Превышение размера → 413, квоты → 507,
  rate → 429.

Ответ upload:

```json
{"media_id":"<sha256 оригинала>","size":123456,"dedup":true}
```

`dedup` присутствует только при попадании в существующий blob.

### 15.2. Поле media в msg

```json
{
  "type":"msg",
  "chat_id":"grp:team",
  "client_msg_id":"...",
  "enc":"signal",
  "payload":"<base64 шифротекста E2E>",
  "media":{
    "blob_id":"<sha256 оригинала>",
    "key":"<base64 AES-ключ файла>",
    "nonce":"<base64 nonce>",
    "size":123456,
    "mime":"image/jpeg",
    "filename":"photo.jpg"
  }
}
```

- `blob_id` — ключ blob'а на сервере (GET `/media/{blob_id}`).
- `key`/`nonce` — ключ и nonce AES-256-GCM; передаются внутри E2E-сообщения,
  сервер их не видит (лежат в payload при enc:"signal"; при enc:"none" — в
  открытом виде, только для отладки).
- Сервер поле `media` не валидирует: читает только `blob_id` (фолбэк —
  `media_id`) и привязывает blob к чату, остальное пробрасывает в MsgOutFrame
  без изменений.

### 15.3. Lifecycle blob'а

- Загрузка → файл `media.root/ab/cd/<sha256>` + `.meta` (владелец, размер,
  чаты, blob_sha256); MemStore обновляет квоту.
- TTL — от mtime файла (72ч по умолчанию). Upload нового файла ставит mtime,
  дедуп — нет; download и `touch` продлевают.
- Janitor раз в `cleanup_interval_min` (по умолчанию 60 мин) удаляет файлы с
  `mtime < now - ttl_hours` вместе с `.meta` и записью в MemStore.
- Это «транзитное хранилище», как msg_buffer, только для файлов. Инвариант
  «история на клиентах» не нарушается.
- Аватарки — отдельный каталог (`media.avatars_root`), TTL их не касается
  (§4.9.6).

## 16. Text formatting (не реализовано)

Направление: структурированные entities внутри payload, а не markup-строка. Причины: E2E-совместимость (payload — шифротекст, внутри JSON {text, entities}, сервер не парсит); нет проблемы экранирования; расширяемость; клиент проще.

Формат (внутри payload после расшифровки):
{
  "text": "Hello bold and code",
  "entities": [
    {"type":"bold","offset":6,"length":4},
    {"type":"code","offset":15,"length":4}
  ]
}

Типы сущностей: bold, italic, strikethrough, code, pre, link (с полем url), spoiler, mention (с client_id). Расширяемо.

Правила:
- offset/length — в Unicode code points (не байтах, не UTF-16).
- Вложенность: entities могут пересекаться (bold+italic) — клиент применяет по диапазонам; вложенные code/pre не пересекаются с другими (валидация на клиенте-отправителе).
- При копировании текста entities теряются — приемлемо.
- Сервер не валидирует entities (не парсит payload); валидация — на клиенте-получателе (неизвестный тип → игнор сущности, текст остаётся).

Совместимость: сейчас payload — plaintext JSON {"text":"..."} либо E2E
шифротекст (enc:"signal"); entities добавляются внутрь того же JSON без
изменения кадров протокола.

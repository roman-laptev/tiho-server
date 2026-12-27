package protocol

import "encoding/json"

const ProtoVersion = 1

// ---- Клиент → сервер ----

type AuthFrame struct {
	Type         string `json:"type"`
	ProtoVersion int    `json:"proto_version"`
	Token        string `json:"token"`
}

type ReplyTo struct {
	Seq     int64  `json:"seq"`
	From    string `json:"from"`
	Preview string `json:"preview"`
}

type ForwardedFrom struct {
	ChatID string `json:"chat_id"`
	From   string `json:"from"`
	Seq    int64  `json:"seq"`
}

type MsgFrame struct {
	Type        string `json:"type"`
	ChatID      string `json:"chat_id"`
	ClientMsgID string `json:"client_msg_id"`
	Enc         string `json:"enc"`
	Payload     string `json:"payload"`
	ClientTS    int64  `json:"client_ts"`
	// To — адресная доставка: доставить (и поставить в очередь) только этому
	// участнику чата. Нужен для SKDM (enc="skdm"): это персональный
	// шифротекст для конкретного получателя, широковещательная рассылка
	// заставила бы остальных участников получать нерасшифровываемые кадры.
	// Пустое значение — обычная доставка всем участникам чата.
	To            *string         `json:"to,omitempty"`
	ReplyTo       *ReplyTo        `json:"reply_to,omitempty"`
	ForwardedFrom *ForwardedFrom  `json:"forwarded_from,omitempty"`
	Media         json.RawMessage `json:"media,omitempty"`
}

type AckFrame struct {
	Type   string `json:"type"`
	ChatID string `json:"chat_id"`
	Seq    int64  `json:"seq"`
}

// MsgCancelFrame — отмена недоставленного сообщения (PROTOCOL.md §4.5).
// Отменяет только то, что ещё лежит в буфере сервера.
type MsgCancelFrame struct {
	Type        string `json:"type"`
	ChatID      string `json:"chat_id"`
	ClientMsgID string `json:"client_msg_id"`
}

// MsgCancelResultFrame — ответ отправителю на msg_cancel.
// status: "cancelled" | "already_delivered" | "not_found".
type MsgCancelResultFrame struct {
	Type        string `json:"type"`
	ChatID      string `json:"chat_id"`
	ClientMsgID string `json:"client_msg_id"`
	Status      string `json:"status"`
}

type ReadFrame struct {
	Type   string `json:"type"`
	ChatID string `json:"chat_id"`
	UpTo   int64  `json:"up_to"`
	ReadTS int64  `json:"read_ts"`
}

type ReactionFrame struct {
	Type   string  `json:"type"`
	ChatID string  `json:"chat_id"`
	Seq    int64   `json:"seq"`
	Emoji  *string `json:"emoji"` // nil = убрать
}

type ReactionOutFrame struct {
	Type     string  `json:"type"`
	ChatID   string  `json:"chat_id"`
	Seq      int64   `json:"seq"`
	From     string  `json:"from"`
	Emoji    *string `json:"emoji"`
	ServerTS int64   `json:"server_ts"`
}

type PresenceQueryFrame struct {
	Type     string `json:"type"`
	ClientID string `json:"client_id"`
}

// PresenceSetFrame — клиент сообщает, что приложение на переднем плане
// (active=true) или ушло в фон (active=false). В фоне соединение может
// оставаться живым (Foreground Service на Android), но для собеседников
// пользователь считается «не в сети» (PROTOCOL.md §3.3).
type PresenceSetFrame struct {
	Type   string `json:"type"`
	Active bool   `json:"active"`
}

// TypingFrame — клиент сообщает, что печатает в чате (PROTOCOL.md §4.12).
// Кадр эфемерный: сервер его не буферизует и не хранит.
type TypingFrame struct {
	Type   string `json:"type"`
	ChatID string `json:"chat_id"`
}

// TypingOutFrame — сервер → остальным участникам чата: кто-то печатает.
// ServerTS — серверное время события (мс, Unix epoch). TTL индикатора
// держит клиент, сервер состояние не хранит.
type TypingOutFrame struct {
	Type     string `json:"type"`
	ChatID   string `json:"chat_id"`
	From     string `json:"from"`
	ServerTS int64  `json:"server_ts"`
}

type PongFrame struct {
	Type string `json:"type"`
	TS   int64  `json:"ts"`
}

// ProfileUpdateFrame — клиент меняет своё отображаемое имя (PROTOCOL.md §4.9).
type ProfileUpdateFrame struct {
	Type        string `json:"type"`
	DisplayName string `json:"display_name"`
}

// KeyRequestFrame — клиент просит собеседника переопубликовать свой
// pre-key bundle (E2E). Используется, когда GET /keys/{to} вернул 404
// (сервер/Redis потерял ключи). Сервер доставляет адресату кадр
// KeyRequestOutFrame, если тот онлайн.
type KeyRequestFrame struct {
	Type string `json:"type"`
	To   string `json:"to"`
}

// CallOfferFrame — клиент начинает звонок адресату `to` (SDP offer,
// PROTOCOL.md §4.13). Получатель узнаёт инициатора из CallOfferOutFrame.From.
// Video — инициатор предлагает видеозвонок; false (поле отсутствует) —
// обычный аудиозвонок.
type CallOfferFrame struct {
	Type   string `json:"type"`
	CallID string `json:"call_id"`
	To     string `json:"to"`
	SDP    string `json:"sdp"`
	Video  bool   `json:"video,omitempty"`
}

// CallAnswerFrame — вызываемый принял звонок (SDP answer). Video — ответ с
// видео (true) или аудио-only (false, поле отсутствует).
type CallAnswerFrame struct {
	Type   string `json:"type"`
	CallID string `json:"call_id"`
	SDP    string `json:"sdp"`
	Video  bool   `json:"video,omitempty"`
}

// CallIceFrame — ICE-кандидат звонка. Candidate пробрасывается сервером
// как есть (json.RawMessage): сервер в содержимое ICE не заглядывает.
type CallIceFrame struct {
	Type      string          `json:"type"`
	CallID    string          `json:"call_id"`
	Candidate json.RawMessage `json:"candidate"`
}

// CallEndFrame — участник завершает звонок. Reason — причина из белого
// списка (CallReasonHangup / CallReasonError); пустое значение = hangup.
type CallEndFrame struct {
	Type   string `json:"type"`
	CallID string `json:"call_id"`
	Reason string `json:"reason"`
}

// CallRejectFrame — вызываемый отклонил входящий звонок.
type CallRejectFrame struct {
	Type   string `json:"type"`
	CallID string `json:"call_id"`
}

// ---- Сервер → клиент ----

type AuthOKFrame struct {
	Type         string        `json:"type"`
	ClientID     string        `json:"client_id"`
	ProtoVersion int           `json:"proto_version"`
	ServerTS     int64         `json:"server_ts"`
	Chats        []ChatView    `json:"chats"`
	ReadHWM      []ReadHWM     `json:"read_hwm"`
	Profiles     []ProfileInfo `json:"profiles"`
	// IceServers — URL ICE-серверов (STUN/TURN) для голосовых звонков:
	// ["stun:host:3478", "turn:host:3478?transport=udp"]. Без credentials:
	// username=client_id и credential=token клиент подставляет сам.
	// Пусто/отсутствует — TURN недоступен (звонки только P2P, либо клиент
	// использует фолбэк host:3478).
	IceServers []string `json:"ice_servers,omitempty"`
}

// ProfileInfo — профиль участника чатов клиента (в auth_ok.profiles).
// LastSeen — время последней активности (мс, Unix epoch), 0 — неизвестно.
type ProfileInfo struct {
	ClientID      string `json:"client_id"`
	DisplayName   string `json:"display_name"`
	AvatarVersion string `json:"avatar_version"`
	LastSeen      int64  `json:"last_seen"`
}

// ProfileUpdateResultFrame — ответ отправителю на profile_update.
// status: "ok" | "invalid_name".
type ProfileUpdateResultFrame struct {
	Type        string `json:"type"`
	DisplayName string `json:"display_name"`
	Status      string `json:"status"`
}

// ProfileFrame — сервер → участникам общих чатов: профиль изменился.
type ProfileFrame struct {
	Type          string `json:"type"`
	ClientID      string `json:"client_id"`
	DisplayName   string `json:"display_name"`
	AvatarVersion string `json:"avatar_version"`
}

// KeyRequestOutFrame — сервер → адресату: собеседник просит переопубликовать
// pre-key bundle (E2E). Клиент в ответ делает POST /keys со своим bundle.
type KeyRequestOutFrame struct {
	Type string `json:"type"`
	From string `json:"from"`
}

// CallOfferOutFrame — сервер → вызываемому: входящий звонок от `from`.
// Video — видеозвонок (false/поле отсутствует — аудиозвонок).
type CallOfferOutFrame struct {
	Type   string `json:"type"`
	CallID string `json:"call_id"`
	From   string `json:"from"`
	SDP    string `json:"sdp"`
	Video  bool   `json:"video,omitempty"`
}

// CallAnswerOutFrame — сервер → инициатору звонка: собеседник принял.
// Video — ответ с видео (true) или аудио-only (false, поле отсутствует).
type CallAnswerOutFrame struct {
	Type   string `json:"type"`
	CallID string `json:"call_id"`
	SDP    string `json:"sdp"`
	Video  bool   `json:"video,omitempty"`
}

// CallIceOutFrame — сервер → собеседнику: ICE-кандидат от `from`.
type CallIceOutFrame struct {
	Type      string          `json:"type"`
	CallID    string          `json:"call_id"`
	From      string          `json:"from"`
	Candidate json.RawMessage `json:"candidate"`
}

// CallEndOutFrame — сервер → собеседнику: звонок завершён.
// Reason: hangup | timeout | offline | error.
type CallEndOutFrame struct {
	Type   string `json:"type"`
	CallID string `json:"call_id"`
	From   string `json:"from"`
	Reason string `json:"reason"`
}

// CallRejectOutFrame — сервер → инициатору: собеседник отклонил звонок.
type CallRejectOutFrame struct {
	Type   string `json:"type"`
	CallID string `json:"call_id"`
	From   string `json:"from"`
}

type ChatView struct {
	ChatID   string          `json:"chat_id"`
	Members  []string        `json:"members"`
	LastSeq  int64           `json:"last_seq"`
	Presence map[string]bool `json:"presence"`
	// Title и AvatarVersion — название и версия аватарки группы (для 1:1 пусто).
	Title         string `json:"title,omitempty"`
	AvatarVersion string `json:"avatar_version,omitempty"`
}

// GroupUpdateFrame — клиент меняет название и/или аватарку группы
// (PROTOCOL.md §4.11). Пустое поле означает «не менять».
type GroupUpdateFrame struct {
	Type          string `json:"type"`
	ChatID        string `json:"chat_id"`
	Title         string `json:"title,omitempty"`
	AvatarVersion string `json:"avatar_version,omitempty"`
}

// GroupUpdateResultFrame — ответ отправителю на group_update.
// status: "ok" | "invalid_name" | "not_member" | "not_group".
type GroupUpdateResultFrame struct {
	Type          string `json:"type"`
	ChatID        string `json:"chat_id"`
	Title         string `json:"title"`
	AvatarVersion string `json:"avatar_version"`
	Status        string `json:"status"`
}

// GroupFrame — сервер → всем участникам группы: название/аватарка изменились.
type GroupFrame struct {
	Type          string `json:"type"`
	ChatID        string `json:"chat_id"`
	Title         string `json:"title"`
	AvatarVersion string `json:"avatar_version"`
}

type ReadHWM struct {
	ChatID string `json:"chat_id"`
	Reader string `json:"reader"`
	UpTo   int64  `json:"up_to"`
	ReadTS int64  `json:"read_ts,omitempty"`
}

type AuthErrFrame struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

// PresenceFrame — статус пользователя (broadcast и ответ на presence_query).
// TS — момент события; LastSeen — время последней активности (мс, 0 — неизвестно).
type PresenceFrame struct {
	Type     string `json:"type"`
	ClientID string `json:"client_id"`
	Online   bool   `json:"online"`
	TS       int64  `json:"ts"`
	LastSeen int64  `json:"last_seen"`
}

type MsgResultFrame struct {
	Type        string      `json:"type"`
	ChatID      string      `json:"chat_id"`
	ClientMsgID string      `json:"client_msg_id"`
	Seq         int64       `json:"seq"`
	ServerTS    int64       `json:"server_ts"`
	Recipients  []Recipient `json:"recipients"`
}

type Recipient struct {
	ClientID string `json:"client_id"`
	Status   string `json:"status"`
	Code     string `json:"code,omitempty"`
}

type MsgOutFrame struct {
	Type        string `json:"type"`
	ChatID      string `json:"chat_id"`
	Seq         int64  `json:"seq"`
	From        string `json:"from"`
	ClientMsgID string `json:"client_msg_id"`
	Enc         string `json:"enc"`
	Payload     string `json:"payload"`
	ClientTS    int64  `json:"client_ts"`
	ServerTS    int64  `json:"server_ts"`
	// To — кадр адресован только этому участнику (см. MsgFrame.To).
	To            *string         `json:"to,omitempty"`
	ReplyTo       *ReplyTo        `json:"reply_to,omitempty"`
	ForwardedFrom *ForwardedFrom  `json:"forwarded_from,omitempty"`
	Media         json.RawMessage `json:"media,omitempty"`
}

type AckOutFrame struct {
	Type     string `json:"type"`
	ChatID   string `json:"chat_id"`
	Seq      int64  `json:"seq"`
	From     string `json:"from"`
	ServerTS int64  `json:"server_ts"`
}

type ReadResultFrame struct {
	Type   string `json:"type"`
	ChatID string `json:"chat_id"`
	UpTo   int64  `json:"up_to"`
	Status string `json:"status"`
}

type ReadOutFrame struct {
	Type     string `json:"type"`
	ChatID   string `json:"chat_id"`
	From     string `json:"from"`
	UpTo     int64  `json:"up_to"`
	ReadTS   int64  `json:"read_ts"`
	ServerTS int64  `json:"server_ts"`
}

type PingFrame struct {
	Type string `json:"type"`
	TS   int64  `json:"ts"`
}

type Ref struct {
	ChatID      string `json:"chat_id,omitempty"`
	ClientMsgID string `json:"client_msg_id,omitempty"`
}

type ErrorFrame struct {
	Type         string `json:"type"`
	Code         string `json:"code"`
	Ref          *Ref   `json:"ref,omitempty"`
	RetryAfterMS int64  `json:"retry_after_ms,omitempty"`
	Message      string `json:"message,omitempty"`
}

// Значения поля enc в кадрах msg (PROTOCOL.md §4.2).
const (
	// EncNone — открытый текст (payload — JSON/строка как есть).
	EncNone = "none"
	// EncAESGCM — устаревший вариант (оставлен для совместимости).
	EncAESGCM = "aesgcm-v1"
	// EncSignal — E2E через libsignal (payload — base64 шифротекста).
	EncSignal = "signal"
	// EncSkdm — служебный кадр с Sender Key Distribution Message для групп
	// (payload — SKDM, зашифрованный 1:1 через Signal). Сервер пересылает
	// его как обычное сообщение, не заглядывая внутрь.
	EncSkdm = "skdm"
)

// Причины завершения звонка (call_end.reason, PROTOCOL.md §4.13).
// hangup и error присылает клиент; timeout и offline — только сервер.
const (
	CallReasonHangup  = "hangup"
	CallReasonTimeout = "timeout"
	CallReasonOffline = "offline"
	CallReasonError   = "error"
)

const (
	ErrInvalidToken      = "invalid_token"
	ErrProtoUnsupported  = "proto_version_unsupported"
	ErrUnknownChat       = "unknown_chat"
	ErrNotAMember        = "not_a_member"
	ErrBufferFull        = "buffer_full"
	ErrBufferFullGlobal  = "buffer_full_global"
	ErrBufferUnavailable = "buffer_unavailable"
	ErrMsgTooLarge       = "msg_too_large"
	ErrBadRequest        = "bad_request"
	ErrRateLimited       = "rate_limited"
)

const (
	CloseNormal        = 1000
	CloseGoingAway     = 1001
	CloseTryAgainLater = 1013
	CloseRateLimited   = 4008
	CloseAuthFailed    = 4401
	CloseAuthTimeout   = 4408
	CloseSuperseded    = 4409
	CloseInternal      = 4500
)

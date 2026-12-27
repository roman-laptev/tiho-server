package hub

import (
	"time"

	"messenger/internal/protocol"
)

// callRingTimeout — сколько звонок ждёт ответа в статусе ringing, после
// чего сервер завершает его с причиной timeout (инвариант 5, PROTOCOL.md §4.13).
const callRingTimeout = 30 * time.Second

// Статусы звонка (внутреннее состояние сервера).
const (
	callStatusRinging   = "ringing"
	callStatusConnected = "connected"
)

// CallState — состояние активного звонка. Только в памяти (без Redis):
// состояние эфемерное, рестарт сервера обрывает звонки (инвариант 4).
// Все поля читаются и меняются только под Hub.mu.
type CallState struct {
	From      string    // инициатор звонка
	To        string    // вызываемый
	Status    string    // ringing | connected
	CreatedAt time.Time // момент создания (call_offer)
	// Video — инициатор запросил видеозвонок (флаг video в call_offer).
	// Факт видео в ответе вызываемого сервер не хранит: он лишь пробрасывает
	// video из call_answer инициатору (деградация до аудио — решение клиента).
	Video bool
	// timer — таймер таймаута ringing; останавливается при ответе/завершении.
	timer *time.Timer
}

// callTimeout — таймаут ожидания ответа: из Deps (для тестов), иначе 30 с.
func (h *Hub) callTimeout() time.Duration {
	if h.deps.CallRingTimeout > 0 {
		return h.deps.CallRingTimeout
	}
	return callRingTimeout
}

// callPeerLocked возвращает собеседника участника from и true, если from
// действительно участвует в звонке. Вызывать под h.mu.
func callPeerLocked(st *CallState, from string) (string, bool) {
	switch from {
	case st.From:
		return st.To, true
	case st.To:
		return st.From, true
	default:
		return "", false
	}
}

// OnCallOffer — инициатор начинает звонок вызываемому (PROTOCOL.md §4.13).
// Только online: офлайн-адресату звонок невозможен (offline-буфера для
// звонков нет), инициатор получает call_end с причиной offline.
func (h *Hub) OnCallOffer(c Conn, f *protocol.CallOfferFrame) {
	from := c.ClientID()
	if f.CallID == "" || f.To == "" || f.To == from || f.SDP == "" {
		h.sendError(c, protocol.ErrBadRequest, nil)
		return
	}

	h.mu.Lock()
	if _, exists := h.calls[f.CallID]; exists {
		// Повтор/подмена call_id: второй звонок с тем же id не создаём
		// (идемпотентность повтора после реконнекта инициатора).
		h.mu.Unlock()
		return
	}
	if _, online := h.conns[f.To]; !online {
		h.mu.Unlock()
		h.sendToConn(c, protocol.CallEndOutFrame{
			Type:   "call_end",
			CallID: f.CallID,
			From:   from,
			Reason: protocol.CallReasonOffline,
		})
		return
	}
	callID := f.CallID
	st := &CallState{
		From:      from,
		To:        f.To,
		Status:    callStatusRinging,
		CreatedAt: time.Now(),
		Video:     f.Video,
	}
	h.calls[callID] = st
	st.timer = time.AfterFunc(h.callTimeout(), func() { h.onCallTimeout(callID) })
	h.mu.Unlock()

	kind := "call offer -> "
	if f.Video {
		kind = "video call offer -> "
	}
	h.deps.Logger.Event(from, kind+f.To)
	h.sendToClient(f.To, protocol.CallOfferOutFrame{
		Type:   "call_offer",
		CallID: callID,
		From:   from,
		SDP:    f.SDP,
		Video:  f.Video,
	})
}

// onCallTimeout — звонок не получил ответа за callTimeout: обоим участникам
// уходит call_end с причиной timeout, состояние удаляется.
func (h *Hub) onCallTimeout(callID string) {
	h.mu.Lock()
	st, ok := h.calls[callID]
	if !ok || st.Status != callStatusRinging {
		h.mu.Unlock()
		return
	}
	from, to := st.From, st.To
	h.mu.Unlock()

	h.deps.Logger.Event(from, "call timeout")
	frame := protocol.CallEndOutFrame{
		Type:   "call_end",
		CallID: callID,
		From:   from,
		Reason: protocol.CallReasonTimeout,
	}
	h.sendToClient(from, frame)
	h.sendToClient(to, frame)
}

// OnCallAnswer — вызываемый принял звонок: статус connected, таймер
// таймаута останавливается, SDP answer уходит инициатору. Ответить может
// только вызываемый (state.To); чужие/неизвестные call_id — молча игнор.
func (h *Hub) OnCallAnswer(c Conn, f *protocol.CallAnswerFrame) {
	from := c.ClientID()
	if f.CallID == "" || f.SDP == "" {
		h.sendError(c, protocol.ErrBadRequest, nil)
		return
	}

	h.mu.Lock()
	st, ok := h.calls[f.CallID]
	if !ok || st.To != from {
		h.mu.Unlock()
		return
	}
	st.Status = callStatusConnected
	if st.timer != nil {
		st.timer.Stop()
		st.timer = nil
	}
	initiator := st.From
	h.mu.Unlock()

	// Video из ответа пробрасываем как есть: false (поле отсутствует) —
	// вызываемый принял звонок только со звуком (деградация до аудио).
	h.sendToClient(initiator, protocol.CallAnswerOutFrame{
		Type:   "call_answer",
		CallID: f.CallID,
		SDP:    f.SDP,
		Video:  f.Video,
	})
}

// OnCallIce — ICE-кандидат пересылается собеседнику по звонку.
// Candidate не разбирается: сервер видит только opaque JSON.
func (h *Hub) OnCallIce(c Conn, f *protocol.CallIceFrame) {
	from := c.ClientID()
	if f.CallID == "" || len(f.Candidate) == 0 {
		h.sendError(c, protocol.ErrBadRequest, nil)
		return
	}

	h.mu.Lock()
	st, ok := h.calls[f.CallID]
	if !ok {
		h.mu.Unlock()
		return
	}
	peer, allowed := callPeerLocked(st, from)
	if !allowed {
		h.mu.Unlock()
		return
	}
	h.mu.Unlock()

	h.sendToClient(peer, protocol.CallIceOutFrame{
		Type:      "call_ice",
		CallID:    f.CallID,
		From:      from,
		Candidate: f.Candidate,
	})
}

// OnCallEnd — участник завершает звонок: состояние удаляется, собеседнику
// уходит call_end. Причина от клиента — только hangup | error (пустая или
// неизвестная трактуется как hangup); timeout/offline подделать нельзя.
func (h *Hub) OnCallEnd(c Conn, f *protocol.CallEndFrame) {
	from := c.ClientID()
	if f.CallID == "" {
		h.sendError(c, protocol.ErrBadRequest, nil)
		return
	}
	reason := protocol.CallReasonHangup
	if f.Reason == protocol.CallReasonError {
		reason = protocol.CallReasonError
	}

	h.mu.Lock()
	st, ok := h.calls[f.CallID]
	if !ok {
		h.mu.Unlock()
		return
	}
	peer, allowed := callPeerLocked(st, from)
	if !allowed {
		h.mu.Unlock()
		return
	}
	if st.timer != nil {
		st.timer.Stop()
	}
	delete(h.calls, f.CallID)
	h.mu.Unlock()

	h.deps.Logger.Event(from, "call end ("+reason+")")
	h.sendToClient(peer, protocol.CallEndOutFrame{
		Type:   "call_end",
		CallID: f.CallID,
		From:   from,
		Reason: reason,
	})
}

// OnCallReject — вызываемый отклонил входящий звонок: состояние удаляется,
// инициатору уходит call_reject. Отклонить может только state.To.
func (h *Hub) OnCallReject(c Conn, f *protocol.CallRejectFrame) {
	from := c.ClientID()
	if f.CallID == "" {
		h.sendError(c, protocol.ErrBadRequest, nil)
		return
	}

	h.mu.Lock()
	st, ok := h.calls[f.CallID]
	if !ok || st.To != from {
		h.mu.Unlock()
		return
	}
	if st.timer != nil {
		st.timer.Stop()
	}
	initiator := st.From
	delete(h.calls, f.CallID)
	h.mu.Unlock()

	h.deps.Logger.Event(from, "call reject")
	h.sendToClient(initiator, protocol.CallRejectOutFrame{
		Type:   "call_reject",
		CallID: f.CallID,
		From:   from,
	})
}

// endCallsOf завершает все звонки участника (его соединение закрылось):
// без этого connected-звонок висел бы в памяти до рестарта сервера.
// Собеседнику уходит call_end с причиной error.
func (h *Hub) endCallsOf(clientID string) {
	type ended struct {
		callID string
		peer   string
	}
	var out []ended

	h.mu.Lock()
	for id, st := range h.calls {
		peer, ok := callPeerLocked(st, clientID)
		if !ok {
			continue
		}
		if st.timer != nil {
			st.timer.Stop()
		}
		delete(h.calls, id)
		out = append(out, ended{callID: id, peer: peer})
	}
	h.mu.Unlock()

	for _, e := range out {
		h.deps.Logger.Event(clientID, "call ended by disconnect")
		h.sendToClient(e.peer, protocol.CallEndOutFrame{
			Type:   "call_end",
			CallID: e.callID,
			From:   clientID,
			Reason: protocol.CallReasonError,
		})
	}
}

// stopCallTimers останавливает все таймеры звонков и очищает состояние.
// Вызывается из Shutdown. Вызывать под h.mu.
func (h *Hub) stopCallTimers() {
	for _, st := range h.calls {
		if st.timer != nil {
			st.timer.Stop()
		}
	}
	h.calls = map[string]*CallState{}
}

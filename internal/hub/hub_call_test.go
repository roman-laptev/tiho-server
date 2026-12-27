package hub_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"messenger/internal/protocol"
	"messenger/internal/readstore"
	"messenger/internal/testclient"
)

// callCandidate — типичный ICE-кандидат (структура RTCIceCandidateInit).
const callCandidate = `{"candidate":"candidate:1 1 udp 1 10.0.0.1 5000 typ host","sdpMid":"0","sdpMLineIndex":0}`

// mustAuthCallClient — dial + auth + auth_ok; соединение закрывается
// автоматически по завершении теста.
func mustAuthCallClient(t *testing.T, url, token string) *testclient.Client {
	t.Helper()
	c := mustDial(t, url)
	if err := c.Auth(token); err != nil {
		t.Fatalf("auth: %v", err)
	}
	if _, err := c.DecodeAuthOK(); err != nil {
		t.Fatalf("auth_ok: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// TestCallOfferAnswerIce — полный цикл звонка: offer → answer → ICE в обе
// стороны → call_end(hangup). Проверяет, что поля кадров (call_id, from,
// sdp, candidate) доходят без искажений.
func TestCallOfferAnswerIce(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustAuthCallClient(t, srv.URL, aliceToken)
	bob := mustAuthCallClient(t, srv.URL, bobToken)

	const callID = "call-1"

	// A → B: offer.
	if err := alice.SendCallOffer(callID, bobID, "v=0 offer"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	offer, err := bob.DecodeCallOffer()
	if err != nil {
		t.Fatalf("call_offer: %v", err)
	}
	if offer.CallID != callID || offer.From != aliceID || offer.SDP != "v=0 offer" {
		t.Fatalf("call_offer = %+v", offer)
	}

	// B → A: answer.
	if err := bob.SendCallAnswer(callID, "v=0 answer"); err != nil {
		t.Fatalf("answer: %v", err)
	}
	answer, err := alice.DecodeCallAnswer()
	if err != nil {
		t.Fatalf("call_answer: %v", err)
	}
	if answer.CallID != callID || answer.SDP != "v=0 answer" {
		t.Fatalf("call_answer = %+v", answer)
	}

	// ICE в обе стороны: candidate пересылается как есть.
	cand := json.RawMessage(callCandidate)
	if err := alice.SendCallIce(callID, cand); err != nil {
		t.Fatalf("ice A: %v", err)
	}
	ice, err := bob.DecodeCallIce()
	if err != nil {
		t.Fatalf("call_ice to bob: %v", err)
	}
	if ice.CallID != callID || ice.From != aliceID || string(ice.Candidate) != string(cand) {
		t.Fatalf("call_ice = %+v (candidate %s)", ice, string(ice.Candidate))
	}
	if err := bob.SendCallIce(callID, cand); err != nil {
		t.Fatalf("ice B: %v", err)
	}
	ice, err = alice.DecodeCallIce()
	if err != nil {
		t.Fatalf("call_ice to alice: %v", err)
	}
	if ice.CallID != callID || ice.From != bobID {
		t.Fatalf("call_ice (alice) = %+v", ice)
	}

	// A завершает звонок: B получает call_end(hangup).
	if err := alice.SendCallEnd(callID, "hangup"); err != nil {
		t.Fatalf("end: %v", err)
	}
	end, err := bob.DecodeCallEnd()
	if err != nil {
		t.Fatalf("call_end: %v", err)
	}
	if end.CallID != callID || end.From != aliceID || end.Reason != "hangup" {
		t.Fatalf("call_end = %+v", end)
	}
}

// TestCallOfferVideo — видеозвонок: call_offer с video:true доставляется
// вызываемому с флагом video:true (сервер пробрасывает флаг).
func TestCallOfferVideo(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustAuthCallClient(t, srv.URL, aliceToken)
	bob := mustAuthCallClient(t, srv.URL, bobToken)

	const callID = "call-video-offer"
	if err := alice.SendCallOfferVideo(callID, bobID, "v=0 offer video"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	offer, err := bob.DecodeCallOffer()
	if err != nil {
		t.Fatalf("call_offer: %v", err)
	}
	if offer.CallID != callID || offer.From != aliceID || offer.SDP != "v=0 offer video" {
		t.Fatalf("call_offer = %+v", offer)
	}
	if !offer.Video {
		t.Fatalf("call_offer.Video = false, want true (%+v)", offer)
	}
}

// TestCallAnswerVideo — видеозвонок состоялся: call_offer(video:true) →
// call_answer(video:true) → инициатор получает call_answer с video:true.
func TestCallAnswerVideo(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustAuthCallClient(t, srv.URL, aliceToken)
	bob := mustAuthCallClient(t, srv.URL, bobToken)

	const callID = "call-video-answer"
	if err := alice.SendCallOfferVideo(callID, bobID, "v=0 offer video"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	if _, err := bob.DecodeCallOffer(); err != nil {
		t.Fatalf("call_offer: %v", err)
	}
	if err := bob.SendCallAnswerVideo(callID, "v=0 answer video"); err != nil {
		t.Fatalf("answer: %v", err)
	}
	answer, err := alice.DecodeCallAnswer()
	if err != nil {
		t.Fatalf("call_answer: %v", err)
	}
	if answer.CallID != callID || answer.SDP != "v=0 answer video" {
		t.Fatalf("call_answer = %+v", answer)
	}
	if !answer.Video {
		t.Fatalf("call_answer.Video = false, want true (%+v)", answer)
	}
}

// TestCallOfferAudioCompat — совместимость: call_offer без поля video
// (старый клиент) доставляется как аудиозвонок, в кадре адресату поля
// video нет вовсе (omitempty).
func TestCallOfferAudioCompat(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustAuthCallClient(t, srv.URL, aliceToken)
	bob := mustAuthCallClient(t, srv.URL, bobToken)

	const callID = "call-audio-offer"
	if err := alice.SendCallOffer(callID, bobID, "v=0 offer audio"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	raw, err := bob.Wait("call_offer")
	if err != nil {
		t.Fatalf("call_offer: %v", err)
	}
	// Поле отсутствует в JSON — старый клиент не увидит незнакомого поля.
	if strings.Contains(string(raw), `"video"`) {
		t.Fatalf("call_offer без video содержит поле video: %s", string(raw))
	}
	var offer protocol.CallOfferOutFrame
	if err := json.Unmarshal(raw, &offer); err != nil {
		t.Fatalf("unmarshal call_offer: %v", err)
	}
	if offer.CallID != callID || offer.From != aliceID {
		t.Fatalf("call_offer = %+v", offer)
	}
	if offer.Video {
		t.Fatalf("call_offer.Video = true, want false (%+v)", offer)
	}
}

// TestCallAnswerAudioCompat — деградация до аудио: инициатор просил видео
// (call_offer video:true), вызываемый ответил без video → инициатор получает
// call_answer с video:false (поле отсутствует в JSON).
func TestCallAnswerAudioCompat(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustAuthCallClient(t, srv.URL, aliceToken)
	bob := mustAuthCallClient(t, srv.URL, bobToken)

	const callID = "call-audio-answer"
	if err := alice.SendCallOfferVideo(callID, bobID, "v=0 offer video"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	if _, err := bob.DecodeCallOffer(); err != nil {
		t.Fatalf("call_offer: %v", err)
	}
	if err := bob.SendCallAnswer(callID, "v=0 answer audio"); err != nil {
		t.Fatalf("answer: %v", err)
	}
	raw, err := alice.Wait("call_answer")
	if err != nil {
		t.Fatalf("call_answer: %v", err)
	}
	if strings.Contains(string(raw), `"video"`) {
		t.Fatalf("call_answer без video содержит поле video: %s", string(raw))
	}
	var answer protocol.CallAnswerOutFrame
	if err := json.Unmarshal(raw, &answer); err != nil {
		t.Fatalf("unmarshal call_answer: %v", err)
	}
	if answer.CallID != callID {
		t.Fatalf("call_answer = %+v", answer)
	}
	if answer.Video {
		t.Fatalf("call_answer.Video = true, want false (%+v)", answer)
	}
}

// TestCallTimeout — звонок без ответа: по таймауту ringing (в тесте
// укорочен до 200 мс; боевой дефолт — 30 с) call_end(timeout) приходит
// обоим участникам.
func TestCallTimeout(t *testing.T) {
	srv, _ := testServerWithCallTimeout(t, 200*time.Millisecond)
	alice := mustAuthCallClient(t, srv.URL, aliceToken)
	bob := mustAuthCallClient(t, srv.URL, bobToken)

	const callID = "call-timeout"
	if err := alice.SendCallOffer(callID, bobID, "v=0 offer"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	if _, err := bob.DecodeCallOffer(); err != nil {
		t.Fatalf("call_offer: %v", err)
	}

	// Никто не отвечает: каждому приходит call_end с причиной timeout.
	for name, c := range map[string]*testclient.Client{"alice": alice, "bob": bob} {
		end, err := c.DecodeCallEnd()
		if err != nil {
			t.Fatalf("%s call_end: %v", name, err)
		}
		if end.CallID != callID || end.Reason != "timeout" {
			t.Fatalf("%s call_end = %+v", name, end)
		}
	}
}

// TestCallOffline — офлайн-получатель: звонок не создаётся, инициатор
// сразу получает call_end с причиной offline.
func TestCallOffline(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustAuthCallClient(t, srv.URL, aliceToken)
	// bob не подключается — он офлайн.

	const callID = "call-offline"
	if err := alice.SendCallOffer(callID, bobID, "v=0 offer"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	end, err := alice.DecodeCallEnd()
	if err != nil {
		t.Fatalf("call_end: %v", err)
	}
	if end.CallID != callID || end.Reason != "offline" {
		t.Fatalf("call_end = %+v", end)
	}
}

// TestCallReject — вызываемый отклоняет звонок: инициатор получает
// call_reject, состояние звонка удаляется (ICE по этому call_id уже
// не доставляется).
func TestCallReject(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustAuthCallClient(t, srv.URL, aliceToken)
	bob := mustAuthCallClient(t, srv.URL, bobToken)

	const callID = "call-reject"
	if err := alice.SendCallOffer(callID, bobID, "v=0 offer"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	if _, err := bob.DecodeCallOffer(); err != nil {
		t.Fatalf("call_offer: %v", err)
	}

	if err := bob.SendCallReject(callID); err != nil {
		t.Fatalf("reject: %v", err)
	}
	rej, err := alice.DecodeCallReject()
	if err != nil {
		t.Fatalf("call_reject: %v", err)
	}
	if rej.CallID != callID || rej.From != bobID {
		t.Fatalf("call_reject = %+v", rej)
	}

	// Состояние удалено: ICE по завершённому звонку не пересылается.
	if err := alice.SendCallIce(callID, json.RawMessage(callCandidate)); err != nil {
		t.Fatalf("ice: %v", err)
	}
	if err := bob.WaitNoFrame("call_ice", 300*time.Millisecond); err != nil {
		t.Fatalf("call_ice after reject: %v", err)
	}
}

// TestCallDisconnect — обрыв связи участника завершает его звонки:
// собеседнику уходит call_end(reason=error) от обрывающегося, состояние
// удаляется (иначе connected-звонок висел бы в памяти до рестарта).
func TestCallDisconnect(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustAuthCallClient(t, srv.URL, aliceToken)
	bob := mustAuthCallClient(t, srv.URL, bobToken)

	const callID = "call-disconnect"
	if err := alice.SendCallOffer(callID, bobID, "v=0 offer"); err != nil {
		t.Fatalf("offer: %v", err)
	}
	if _, err := bob.DecodeCallOffer(); err != nil {
		t.Fatalf("call_offer: %v", err)
	}
	if err := bob.SendCallAnswer(callID, "v=0 answer"); err != nil {
		t.Fatalf("answer: %v", err)
	}
	if _, err := alice.DecodeCallAnswer(); err != nil {
		t.Fatalf("call_answer: %v", err)
	}

	// bob отваливается: alice получает call_end(error) от bob.
	bob.Close()
	end, err := alice.DecodeCallEnd()
	if err != nil {
		t.Fatalf("call_end: %v", err)
	}
	if end.CallID != callID || end.From != bobID || end.Reason != "error" {
		t.Fatalf("call_end = %+v", end)
	}
}

// TestAuthOKIceServers — URL ICE-серверов из конфига TURN приходят в
// auth_ok.ice_servers (без credentials — их подставляет клиент).
// Без TURN поле отсутствует (omitempty) — клиент применит фолбэк.
func TestAuthOKIceServers(t *testing.T) {
	want := []string{
		"stun:turn.example.com:3478",
		"turn:turn.example.com:3478?transport=udp",
	}
	srv, _ := testServerWithOptions(t, testServerOpts{
		readStore:  readstore.NewNoopReadStore(),
		iceServers: want,
	})
	c := mustDial(t, srv.URL)
	if err := c.Auth(aliceToken); err != nil {
		t.Fatalf("auth: %v", err)
	}
	t.Cleanup(c.Close)
	ok, err := c.DecodeAuthOK()
	if err != nil {
		t.Fatalf("auth_ok: %v", err)
	}
	if len(ok.IceServers) != len(want) {
		t.Fatalf("ice_servers = %v, want %v", ok.IceServers, want)
	}
	for i := range want {
		if ok.IceServers[i] != want[i] {
			t.Fatalf("ice_servers[%d] = %q, want %q", i, ok.IceServers[i], want[i])
		}
	}

	// Без TURN (IceServers не заданы) — поле пустое.
	srv2, _ := testServer(t)
	c2 := mustDial(t, srv2.URL)
	if err := c2.Auth(aliceToken); err != nil {
		t.Fatalf("auth: %v", err)
	}
	t.Cleanup(c2.Close)
	ok2, err := c2.DecodeAuthOK()
	if err != nil {
		t.Fatalf("auth_ok: %v", err)
	}
	if len(ok2.IceServers) != 0 {
		t.Fatalf("ice_servers = %v, want empty", ok2.IceServers)
	}
}

// TestCallRateLimit — signaling-кадры звонков ограничены общей корзиной
// (10/сек, burst 20): пачка сверх burst получает error rate_limited.
func TestCallRateLimit(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustAuthCallClient(t, srv.URL, aliceToken)

	for i := 0; i < 25; i++ {
		if err := alice.SendCallIce("burst", json.RawMessage(callCandidate)); err != nil {
			t.Fatalf("ice %d: %v", i, err)
		}
	}
	e, err := alice.DecodeError()
	if err != nil {
		t.Fatalf("error: %v", err)
	}
	if e.Code != "rate_limited" {
		t.Fatalf("code = %q, want rate_limited", e.Code)
	}
}

package media

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"image"
	"image/color"
	"image/jpeg"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"messenger/internal/chats"
	"messenger/internal/profile"
)

// makeJPEG — генерирует JPEG заданного размера (для тестов валидации).
func makeJPEG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for x := 0; x < w; x++ {
		for y := 0; y < h; y++ {
			img.Set(x, y, color.RGBA{R: uint8(x % 256), G: uint8(y % 256), B: 128, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 80}); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// setupAvatarHandlers — Handlers с AvatarStore и профилями во временном каталоге.
func setupAvatarHandlers(t *testing.T) (*Handlers, *profile.Store, string) {
	t.Helper()
	h, dir := setupHandlers(t)

	avatarsRoot := filepath.Join(dir, "avatars")
	av, err := NewAvatarStore(avatarsRoot)
	if err != nil {
		t.Fatal(err)
	}
	profiles, err := profile.Open(filepath.Join(dir, "profiles.json"))
	if err != nil {
		t.Fatal(err)
	}
	h.Avatars = av
	h.Profiles = profiles
	return h, profiles, avatarsRoot
}

// putAvatar — выполняет PUT /avatar с телом data и токеном.
func putAvatar(t *testing.T, h *Handlers, token string, data []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPut, "/avatar", bytes.NewReader(data))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "image/jpeg")
	rec := httptest.NewRecorder()
	h.UploadAvatar(rec, req)
	return rec
}

// TestValidateAvatar — базовая валидация: JPEG, квадрат, размер.
func TestValidateAvatar(t *testing.T) {
	square := makeJPEG(t, 64, 64)
	if err := ValidateAvatar(square); err != nil {
		t.Fatalf("square jpeg: want ok, got %v", err)
	}
	if err := ValidateAvatar(makeJPEG(t, 64, 32)); err != ErrAvatarNotSquare {
		t.Fatalf("non-square: want ErrAvatarNotSquare, got %v", err)
	}
	if err := ValidateAvatar([]byte("not a jpeg at all")); err != ErrAvatarNotJPEG {
		t.Fatalf("not jpeg: want ErrAvatarNotJPEG, got %v", err)
	}
	big := make([]byte, MaxAvatarBytes+1)
	copy(big, square)
	if err := ValidateAvatar(big); err != ErrAvatarTooLarge {
		t.Fatalf("too large: want ErrAvatarTooLarge, got %v", err)
	}
}

// TestUploadAvatarOK — успешная загрузка: 200, версия = sha256, профиль обновлён.
func TestUploadAvatarOK(t *testing.T) {
	h, profiles, avatarsRoot := setupAvatarHandlers(t)
	data := makeJPEG(t, 64, 64)

	rec := putAvatar(t, h, "tok-a", data)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	sum := sha256.Sum256(data)
	want := hex.EncodeToString(sum[:])
	if got := profiles.Get("alice").AvatarVersion; got != want {
		t.Fatalf("profile version: want %s, got %s", want, got)
	}
	if _, err := os.Stat(AvatarPath(avatarsRoot, want)); err != nil {
		t.Fatalf("avatar file not stored: %v", err)
	}
}

// TestUploadAvatarUnauthorized — без токена 401.
func TestUploadAvatarUnauthorized(t *testing.T) {
	h, _, _ := setupAvatarHandlers(t)
	rec := putAvatar(t, h, "", makeJPEG(t, 64, 64))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("want 401, got %d", rec.Code)
	}
}

// TestUploadAvatarNotSquare — неквадратная картинка → 400.
func TestUploadAvatarNotSquare(t *testing.T) {
	h, _, _ := setupAvatarHandlers(t)
	rec := putAvatar(t, h, "tok-a", makeJPEG(t, 64, 32))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", rec.Code)
	}
}

// TestUploadAvatarNotJPEG — не JPEG → 400.
func TestUploadAvatarNotJPEG(t *testing.T) {
	h, _, _ := setupAvatarHandlers(t)
	rec := putAvatar(t, h, "tok-a", []byte("plain text"))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", rec.Code)
	}
}

// TestUploadAvatarTooLarge — больше 512 KB → 413.
func TestUploadAvatarTooLarge(t *testing.T) {
	h, _, _ := setupAvatarHandlers(t)
	big := make([]byte, MaxAvatarBytes+10)
	copy(big, makeJPEG(t, 64, 64))
	rec := putAvatar(t, h, "tok-a", big)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("want 413, got %d", rec.Code)
	}
}

// TestUploadAvatarLarge1024 — новая клиентская аватарка 1024×1024 (нужна для
// полноэкранного показа) проходит лимит 512 KB.
func TestUploadAvatarLarge1024(t *testing.T) {
	h, profiles, _ := setupAvatarHandlers(t)
	data := makeJPEG(t, 1024, 1024)
	if len(data) > MaxAvatarBytes {
		t.Fatalf("тестовый JPEG %d байт больше лимита %d", len(data), MaxAvatarBytes)
	}

	rec := putAvatar(t, h, "tok-a", data)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if got := profiles.Get("alice").AvatarVersion; got == "" {
		t.Fatal("версия аватарки не обновлена")
	}
}

// TestUploadAvatarDedup — повторная загрузка того же файла: та же версия, файл один.
func TestUploadAvatarDedup(t *testing.T) {
	h, profiles, _ := setupAvatarHandlers(t)
	data := makeJPEG(t, 64, 64)

	rec1 := putAvatar(t, h, "tok-a", data)
	rec2 := putAvatar(t, h, "tok-b", data)
	if rec1.Code != http.StatusOK || rec2.Code != http.StatusOK {
		t.Fatalf("want 200/200, got %d/%d", rec1.Code, rec2.Code)
	}
	if profiles.Get("alice").AvatarVersion != profiles.Get("bob").AvatarVersion {
		t.Fatal("same content should produce same version")
	}
}

// TestUploadAvatarCallback — после загрузки вызывается OnAvatarChanged.
func TestUploadAvatarCallback(t *testing.T) {
	h, _, _ := setupAvatarHandlers(t)
	var gotID, gotVersion string
	h.OnAvatarChanged = func(clientID, version string) {
		gotID, gotVersion = clientID, version
	}
	rec := putAvatar(t, h, "tok-a", makeJPEG(t, 64, 64))
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", rec.Code)
	}
	if gotID != "alice" || gotVersion == "" {
		t.Fatalf("callback: want alice/<version>, got %s/%s", gotID, gotVersion)
	}
}

// setupGroupAvatarHandlers — Handlers с группами: чат grp:team (alice, bob),
// чат c1 (alice, bob) и чат c2 (alice, eve). Группа — только grp:team.
func setupGroupAvatarHandlers(t *testing.T) (*Handlers, *profile.Store, string) {
	t.Helper()
	h, dir := setupHandlers(t)

	// Перезаписываем chats.json: добавляем группу grp:team.
	chatsPath := filepath.Join(dir, "chats.json")
	chatsJSON := `[{"chat_id":"c1","members":["alice","bob"]},` +
		`{"chat_id":"c2","members":["alice","eve"]},` +
		`{"chat_id":"grp:team","members":["alice","bob"]}]`
	if err := os.WriteFile(chatsPath, []byte(chatsJSON), 0644); err != nil {
		t.Fatal(err)
	}
	chatsRepo, err := chats.Load(chatsPath)
	if err != nil {
		t.Fatal(err)
	}
	h.Chats = chatsRepo

	avatarsRoot := filepath.Join(dir, "avatars")
	av, err := NewAvatarStore(avatarsRoot)
	if err != nil {
		t.Fatal(err)
	}
	profiles, err := profile.Open(filepath.Join(dir, "profiles.json"))
	if err != nil {
		t.Fatal(err)
	}
	groupsStore, err := profile.Open(filepath.Join(dir, "groups.json"))
	if err != nil {
		t.Fatal(err)
	}
	h.Avatars = av
	h.Profiles = profiles
	h.Groups = groupsStore
	return h, groupsStore, avatarsRoot
}

// putGroupAvatar — PUT /avatar?chat_id=... с телом data и токеном.
func putGroupAvatar(t *testing.T, h *Handlers, token, chatID string, data []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPut, "/avatar?chat_id="+chatID, bytes.NewReader(data))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "image/jpeg")
	rec := httptest.NewRecorder()
	h.UploadAvatar(rec, req)
	return rec
}

// getAvatar — GET /avatar/{sha} с токеном.
func getAvatar(t *testing.T, h *Handlers, token, sha string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/avatar/"+sha, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.DownloadAvatar(rec, req)
	return rec
}

// TestUploadGroupAvatarOK — участник группы загружает аватарку: 200,
// версия сохраняется в groups.json, профиль пользователя не меняется.
func TestUploadGroupAvatarOK(t *testing.T) {
	h, groupsStore, avatarsRoot := setupGroupAvatarHandlers(t)
	data := makeJPEG(t, 64, 64)

	rec := putGroupAvatar(t, h, "tok-a", "grp:team", data)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	sum := sha256.Sum256(data)
	want := hex.EncodeToString(sum[:])
	if got := groupsStore.Get("grp:team").AvatarVersion; got != want {
		t.Fatalf("group version: want %s, got %s", want, got)
	}
	if got := h.Profiles.Get("alice").AvatarVersion; got != "" {
		t.Fatalf("user profile must stay untouched, got %s", got)
	}
	if _, err := os.Stat(AvatarPath(avatarsRoot, want)); err != nil {
		t.Fatalf("avatar file not stored: %v", err)
	}
}

// TestUploadGroupAvatarNotMember — не-участник группы → 403.
func TestUploadGroupAvatarNotMember(t *testing.T) {
	h, _, _ := setupGroupAvatarHandlers(t)
	rec := putGroupAvatar(t, h, "tok-e", "grp:team", makeJPEG(t, 64, 64))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("want 403, got %d", rec.Code)
	}
}

// TestUploadGroupAvatarNotGroup — chat_id не группа → 400.
func TestUploadGroupAvatarNotGroup(t *testing.T) {
	h, _, _ := setupGroupAvatarHandlers(t)
	rec := putGroupAvatar(t, h, "tok-a", "c1", makeJPEG(t, 64, 64))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", rec.Code)
	}
}

// TestUploadGroupAvatarCallback — после загрузки вызывается OnGroupAvatarChanged.
func TestUploadGroupAvatarCallback(t *testing.T) {
	h, _, _ := setupGroupAvatarHandlers(t)
	var gotChat, gotVersion string
	h.OnGroupAvatarChanged = func(chatID, version string) {
		gotChat, gotVersion = chatID, version
	}
	rec := putGroupAvatar(t, h, "tok-a", "grp:team", makeJPEG(t, 64, 64))
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", rec.Code)
	}
	if gotChat != "grp:team" || gotVersion == "" {
		t.Fatalf("callback: want grp:team/<version>, got %s/%s", gotChat, gotVersion)
	}
}

// TestDownloadGroupAvatar — участник группы скачивает (200), посторонний — 403.
func TestDownloadGroupAvatar(t *testing.T) {
	h, _, _ := setupGroupAvatarHandlers(t)
	data := makeJPEG(t, 64, 64)
	rec := putGroupAvatar(t, h, "tok-a", "grp:team", data)
	if rec.Code != http.StatusOK {
		t.Fatalf("upload: want 200, got %d", rec.Code)
	}
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])

	if got := getAvatar(t, h, "tok-b", sha); got.Code != http.StatusOK {
		t.Fatalf("member download: want 200, got %d", got.Code)
	}
	if got := getAvatar(t, h, "tok-e", sha); got.Code != http.StatusForbidden {
		t.Fatalf("outsider download: want 403, got %d", got.Code)
	}
}

// TestResetDanglingAvatars — версия без файла на диске обнуляется.
func TestResetDanglingAvatars(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "avatars")
	av, err := NewAvatarStore(root)
	if err != nil {
		t.Fatal(err)
	}
	data := makeJPEG(t, 32, 32)
	sum := sha256.Sum256(data)
	present := hex.EncodeToString(sum[:])
	if err := av.Put(context.Background(), present, data); err != nil {
		t.Fatal(err)
	}

	versions := map[string]string{
		"alice": present,           // файл есть — не трогаем
		"bob":   "deadbeef" + "00", // файла нет — обнулить
	}
	reset := map[string]bool{}
	n := ResetDanglingAvatars(root, versions, func(id string) error {
		reset[id] = true
		return nil
	})
	if n != 1 || !reset["bob"] || reset["alice"] {
		t.Fatalf("want only bob reset, got n=%d reset=%v", n, reset)
	}
}

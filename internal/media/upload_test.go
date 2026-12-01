package media

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// sha256Hex — hex-строка sha256 от данных.
func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// doUpload — POST /media?sha256=...&blob_sha256=... с телом body.
// Возвращает HTTP-код и распарсенный JSON-ответ (если есть).
func doUpload(t *testing.T, h *Handlers, token, sha, blobSHA string, body []byte) (int, map[string]any) {
	t.Helper()
	url := "/media?sha256=" + sha + "&blob_sha256=" + blobSHA
	req := httptest.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.Upload(rec, req)
	var out map[string]any
	if rec.Body.Len() > 0 {
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
	}
	return rec.Code, out
}

// TestUploadDedupSameOriginal — повторная загрузка того же оригинала
// (тот же шифротекст) возвращает тот же media_id и не пишет новую копию.
func TestUploadDedupSameOriginal(t *testing.T) {
	h, _ := setupHandlers(t)

	original := []byte("hello world")  // «оригинал»
	sha := sha256Hex(original)         // ключ дедупа
	cipher := []byte("encrypted-body") // «шифротекст»
	blobSHA := sha256Hex(cipher)

	code, resp := doUpload(t, h, "tok-a", sha, blobSHA, cipher)
	if code != http.StatusOK {
		t.Fatalf("first upload: want 200, got %d", code)
	}
	if resp["media_id"] != sha {
		t.Fatalf("first upload: media_id = %v, want %s", resp["media_id"], sha)
	}

	// Повторная загрузка того же оригинала с тем же шифротекстом.
	code, resp = doUpload(t, h, "tok-a", sha, blobSHA, cipher)
	if code != http.StatusOK {
		t.Fatalf("second upload: want 200, got %d", code)
	}
	if resp["media_id"] != sha {
		t.Fatalf("second upload: media_id = %v, want %s", resp["media_id"], sha)
	}
	if resp["dedup"] != true {
		t.Fatalf("second upload: want dedup=true, got %v", resp["dedup"])
	}
}

// TestUploadConflictDifferentCipher — тот же оригинал, но другой шифротекст
// (другой ключ/IV) → 409 Conflict.
func TestUploadConflictDifferentCipher(t *testing.T) {
	h, _ := setupHandlers(t)

	original := []byte("same original")
	sha := sha256Hex(original)

	cipher1 := []byte("cipher-one")
	code, _ := doUpload(t, h, "tok-a", sha, sha256Hex(cipher1), cipher1)
	if code != http.StatusOK {
		t.Fatalf("first upload: want 200, got %d", code)
	}

	cipher2 := []byte("cipher-two") // другой шифротекст того же оригинала
	code, _ = doUpload(t, h, "tok-a", sha, sha256Hex(cipher2), cipher2)
	if code != http.StatusConflict {
		t.Fatalf("conflict upload: want 409, got %d", code)
	}
}

// TestUploadBlobSHA256Mismatch — тело не совпадает с blob_sha256 → 400.
func TestUploadBlobSHA256Mismatch(t *testing.T) {
	h, _ := setupHandlers(t)

	original := []byte("orig")
	sha := sha256Hex(original)
	body := []byte("body")
	wrongBlobSHA := sha256Hex([]byte("something else"))

	code, _ := doUpload(t, h, "tok-a", sha, wrongBlobSHA, body)
	if code != http.StatusBadRequest {
		t.Fatalf("mismatch: want 400, got %d", code)
	}
}

// TestUploadMissingBlobSHA256 — без blob_sha256 → 400.
func TestUploadMissingBlobSHA256(t *testing.T) {
	h, _ := setupHandlers(t)

	original := []byte("orig")
	sha := sha256Hex(original)
	body := []byte("body")

	req := httptest.NewRequest(http.MethodPost, "/media?sha256="+sha, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok-a")
	rec := httptest.NewRecorder()
	h.Upload(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing blob_sha256: want 400, got %d", rec.Code)
	}
}

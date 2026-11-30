package keystore

import (
	"bytes"
	"context"
	"testing"
)

// Тесты работают в in-memory режиме (rdb == nil): Redis не требуется.

func TestPutGet(t *testing.T) {
	s := New(nil)
	ctx := context.Background()

	if _, ok := s.Get(ctx, "alice"); ok {
		t.Fatal("ожидали отсутствие ключей до Put")
	}

	bundle := []byte(`{"identity_key":"abc"}`)
	if err := s.Put(ctx, "alice", bundle); err != nil {
		t.Fatalf("Put: %v", err)
	}

	got, ok := s.Get(ctx, "alice")
	if !ok {
		t.Fatal("ожидали наличие ключей после Put")
	}
	if !bytes.Equal(got, bundle) {
		t.Fatalf("bundle не совпал: got %q want %q", got, bundle)
	}
}

func TestPutOverwrites(t *testing.T) {
	s := New(nil)
	ctx := context.Background()

	_ = s.Put(ctx, "bob", []byte("v1"))
	_ = s.Put(ctx, "bob", []byte("v2"))

	got, ok := s.Get(ctx, "bob")
	if !ok {
		t.Fatal("ожидали наличие ключей")
	}
	if string(got) != "v2" {
		t.Fatalf("ожидали перезапись на v2, got %q", got)
	}
}

func TestGetMissing(t *testing.T) {
	s := New(nil)
	if _, ok := s.Get(context.Background(), "nobody"); ok {
		t.Fatal("ожидали отсутствие ключей для неизвестного пользователя")
	}
}

func TestPutEmptyIgnored(t *testing.T) {
	s := New(nil)
	ctx := context.Background()

	// Пустой client_id или пустой bundle — no-op, не паникуем.
	if err := s.Put(ctx, "", []byte("x")); err != nil {
		t.Fatalf("Put с пустым id: %v", err)
	}
	if err := s.Put(ctx, "carol", nil); err != nil {
		t.Fatalf("Put с пустым bundle: %v", err)
	}
	if _, ok := s.Get(ctx, "carol"); ok {
		t.Fatal("пустой bundle не должен сохраняться")
	}
}

func TestPutCopiesBuffer(t *testing.T) {
	s := New(nil)
	ctx := context.Background()

	buf := []byte("original")
	_ = s.Put(ctx, "dave", buf)
	// Меняем исходный буфер — сохранённая копия не должна измениться.
	buf[0] = 'X'

	got, _ := s.Get(ctx, "dave")
	if string(got) != "original" {
		t.Fatalf("ожидали копию 'original', got %q", got)
	}
}

func TestDelete(t *testing.T) {
	s := New(nil)
	ctx := context.Background()

	_ = s.Put(ctx, "erin", []byte("k"))
	s.Delete(ctx, "erin")
	if _, ok := s.Get(ctx, "erin"); ok {
		t.Fatal("после Delete ключей быть не должно")
	}
}

func TestAvailableWithoutRedis(t *testing.T) {
	s := New(nil)
	if s.Available() {
		t.Fatal("без Redis Available должен быть false")
	}
}

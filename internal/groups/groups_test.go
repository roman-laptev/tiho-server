package groups

import (
	"path/filepath"
	"testing"
)

// Отсутствие файла — не ошибка: пустой набор.
func TestOpenMissingFile(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "groups.json"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if s.Len() != 0 {
		t.Fatalf("Len = %d, want 0", s.Len())
	}
}

// Запись и чтение названия/аватарки группы.
func TestSetAndGet(t *testing.T) {
	path := filepath.Join(t.TempDir(), "groups.json")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := s.SetDisplayName("grp:1", "Друзья"); err != nil {
		t.Fatalf("SetDisplayName: %v", err)
	}
	if err := s.SetAvatarVersion("grp:1", "abc123"); err != nil {
		t.Fatalf("SetAvatarVersion: %v", err)
	}

	// Перечитываем с диска — данные должны сохраниться.
	s2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	g := s2.Get("grp:1")
	if g.DisplayName != "Друзья" {
		t.Fatalf("DisplayName = %q, want %q", g.DisplayName, "Друзья")
	}
	if g.AvatarVersion != "abc123" {
		t.Fatalf("AvatarVersion = %q, want %q", g.AvatarVersion, "abc123")
	}
}

// Неизвестная группа — пустой профиль.
func TestGetUnknown(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "groups.json"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	g := s.Get("grp:nope")
	if g.DisplayName != "" || g.AvatarVersion != "" {
		t.Fatalf("Get unknown = %+v, want empty", g)
	}
}

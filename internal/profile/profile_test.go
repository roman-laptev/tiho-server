package profile

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestValidateName(t *testing.T) {
	cases := []struct {
		in   string
		want string
		ok   bool
	}{
		{"  Алиса  ", "Алиса", true},
		{"bob", "bob", true},
		{"", "", false},
		{"   ", "", false},
		{strings.Repeat("я", MaxNameRunes), strings.Repeat("я", MaxNameRunes), true},
		{strings.Repeat("я", MaxNameRunes+1), "", false},
		{"a\x00b", "", false},
		{"a\nb", "", false},
	}
	for _, c := range cases {
		got, ok := ValidateName(c.in)
		if ok != c.ok || got != c.want {
			t.Errorf("ValidateName(%q) = (%q,%v), want (%q,%v)", c.in, got, ok, c.want, c.ok)
		}
	}
}

func TestOpenMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profiles.json")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if s.Len() != 0 {
		t.Fatalf("Len = %d, want 0", s.Len())
	}
	if p := s.Get("alice"); p.DisplayName != "" || p.AvatarVersion != "" {
		t.Fatalf("Get(alice) = %+v, want zero", p)
	}
}

func TestSetAndReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profiles.json")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := s.SetDisplayName("alice", "Алиса"); err != nil {
		t.Fatalf("SetDisplayName: %v", err)
	}
	if err := s.SetAvatarVersion("alice", "abc123"); err != nil {
		t.Fatalf("SetAvatarVersion: %v", err)
	}
	if err := s.SetDisplayName("bob", "Боб"); err != nil {
		t.Fatalf("SetDisplayName bob: %v", err)
	}

	// Файл должен существовать и не оставлять .tmp.
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("profiles.json: %v", err)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("tmp file left behind: %v", err)
	}

	// Перезагрузка с диска — данные на месте.
	s2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	p := s2.Get("alice")
	if p.DisplayName != "Алиса" || p.AvatarVersion != "abc123" {
		t.Fatalf("alice after reload = %+v", p)
	}
	if p := s2.Get("bob"); p.DisplayName != "Боб" {
		t.Fatalf("bob after reload = %+v", p)
	}
	if s2.Len() != 2 {
		t.Fatalf("Len = %d, want 2", s2.Len())
	}
}

func TestAllReturnsCopy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profiles.json")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := s.SetDisplayName("alice", "Алиса"); err != nil {
		t.Fatalf("SetDisplayName: %v", err)
	}
	all := s.All()
	all["alice"] = Profile{DisplayName: "hacked"}
	if got := s.Get("alice").DisplayName; got != "Алиса" {
		t.Fatalf("All() leaked internal map: %q", got)
	}
}

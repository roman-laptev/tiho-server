// Package profile хранит профили пользователей (отображаемое имя и версию
// аватарки). Источник истины — файл profiles.json на диске, в памяти — зеркало.
// Redis не используется: профили должны переживать потерю Redis.
package profile

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// MaxNameRunes — максимальная длина отображаемого имени (в рунах).
const MaxNameRunes = 32

// Profile — профиль одного пользователя.
type Profile struct {
	DisplayName   string `json:"display_name"`
	AvatarVersion string `json:"avatar_version"`
}

// Store — профили в памяти + атомарная запись на диск.
type Store struct {
	mu   sync.RWMutex
	path string
	m    map[string]Profile
}

// Open читает profiles.json. Отсутствие файла — не ошибка (пустой набор).
func Open(path string) (*Store, error) {
	s := &Store{path: path, m: map[string]Profile{}}
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return s, nil
		}
		return nil, err
	}
	if len(b) == 0 {
		return s, nil
	}
	var m map[string]Profile
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	if m != nil {
		s.m = m
	}
	return s, nil
}

// Get возвращает профиль пользователя (нулевой, если его нет).
func (s *Store) Get(clientID string) Profile {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.m[clientID]
}

// All возвращает копию всех профилей.
func (s *Store) All() map[string]Profile {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]Profile, len(s.m))
	for k, v := range s.m {
		out[k] = v
	}
	return out
}

// Len — количество профилей.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.m)
}

// SetDisplayName сохраняет отображаемое имя (имя должно быть уже провалидировано).
func (s *Store) SetDisplayName(clientID, name string) error {
	return s.update(clientID, func(p *Profile) { p.DisplayName = name })
}

// SetAvatarVersion сохраняет версию аватарки (sha256 hex).
func (s *Store) SetAvatarVersion(clientID, version string) error {
	return s.update(clientID, func(p *Profile) { p.AvatarVersion = version })
}

// update меняет профиль под мьютексом и атомарно пишет файл.
func (s *Store) update(clientID string, fn func(*Profile)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.m[clientID]
	fn(&p)
	s.m[clientID] = p
	return s.saveLocked()
}

// saveLocked пишет profiles.json атомарно (tmp + rename). Вызывать под мьютексом.
func (s *Store) saveLocked() error {
	b, err := json.MarshalIndent(s.m, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(s.path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

// ValidateName нормализует имя: обрезает пробелы, проверяет длину 1..32 руны
// и отсутствие управляющих символов. Возвращает нормализованное имя и ok.
func ValidateName(s string) (string, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", false
	}
	if utf8.RuneCountInString(s) > MaxNameRunes {
		return "", false
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return "", false
		}
	}
	return s, true
}

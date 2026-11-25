// Package groups хранит имя и версию аватарки групповых чатов.
//
// Формат совпадает с профилями пользователей ({display_name, avatar_version}),
// поэтому мы переиспользуем profile.Store, но с отдельным файлом groups.json:
// chats.json — конфиг админа (состав чатов), groups.json — пользовательские
// данные (название и аватарка группы). Источник истины — файл на диске.
package groups

import (
	"messenger/internal/profile"
)

// Store — имя/аватарка групп. Тонкая обёртка над profile.Store.
type Store struct {
	*profile.Store
}

// Open читает groups.json. Отсутствие файла — не ошибка (пустой набор).
func Open(path string) (*Store, error) {
	s, err := profile.Open(path)
	if err != nil {
		return nil, err
	}
	return &Store{Store: s}, nil
}

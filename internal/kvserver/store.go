package kvserver

import (
	"github.com/kv-storage/kv-storage-go/internal/skiplist"
)

// Store 基于跳表的 KV 存储（对齐 C++ m_skipList，默认 6 层）
type Store struct {
	sl *skiplist.SkipList
}

func NewStore() *Store {
	return &Store{sl: skiplist.New(6)}
}

func (s *Store) Get(key string) (string, bool) {
	return s.sl.Search(key)
}

func (s *Store) Put(key, value string) {
	s.sl.InsertSet(key, value)
}

func (s *Store) Append(key, value string) {
	if old, ok := s.sl.Search(key); ok {
		s.sl.InsertSet(key, old+value)
	} else {
		s.sl.InsertSet(key, value)
	}
}

func (s *Store) Dump() ([]byte, error) {
	return s.sl.Dump()
}

func (s *Store) Load(data []byte) error {
	return s.sl.Load(data)
}

package skiplist

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
)

const defaultMaxLevel = 6
const probability = 0.5

type node struct {
	key   string
	value string
	next  []*node
}

// SkipList 有序 KV 跳表（对齐 C++ SkipList，max_level 默认 6）
type SkipList struct {
	mu          sync.RWMutex
	maxLevel    int
	level       int
	header      *node
	elementCount int
}

func New(maxLevel int) *SkipList {
	if maxLevel <= 0 {
		maxLevel = defaultMaxLevel
	}
	h := &node{next: make([]*node, maxLevel+1)}
	return &SkipList{
		maxLevel: maxLevel,
		header:   h,
	}
}

func (s *SkipList) randomLevel() int {
	lvl := 0
	for rand.Float64() < probability && lvl < s.maxLevel {
		lvl++
	}
	return lvl
}

func (s *SkipList) Search(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cur := s.header
	for i := s.level; i >= 0; i-- {
		for cur.next[i] != nil && cur.next[i].key < key {
			cur = cur.next[i]
		}
	}
	cur = cur.next[0]
	if cur != nil && cur.key == key {
		return cur.value, true
	}
	return "", false
}

func (s *SkipList) InsertSet(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.searchUnlocked(key); ok {
		if v == value {
			return
		}
		s.deleteUnlocked(key)
	}
	s.insertUnlocked(key, value)
}

func (s *SkipList) searchUnlocked(key string) (string, bool) {
	cur := s.header
	for i := s.level; i >= 0; i-- {
		for cur.next[i] != nil && cur.next[i].key < key {
			cur = cur.next[i]
		}
	}
	cur = cur.next[0]
	if cur != nil && cur.key == key {
		return cur.value, true
	}
	return "", false
}

func (s *SkipList) insertUnlocked(key, value string) {
	update := make([]*node, s.maxLevel+1)
	cur := s.header
	for i := s.level; i >= 0; i-- {
		for cur.next[i] != nil && cur.next[i].key < key {
			cur = cur.next[i]
		}
		update[i] = cur
	}
	cur = cur.next[0]
	if cur != nil && cur.key == key {
		return
	}
	lvl := s.randomLevel()
	if lvl > s.level {
		for i := s.level + 1; i <= lvl; i++ {
			update[i] = s.header
		}
		s.level = lvl
	}
	n := &node{key: key, value: value, next: make([]*node, lvl+1)}
	for i := 0; i <= lvl; i++ {
		n.next[i] = update[i].next[i]
		update[i].next[i] = n
	}
	s.elementCount++
}

func (s *SkipList) deleteUnlocked(key string) {
	update := make([]*node, s.maxLevel+1)
	cur := s.header
	for i := s.level; i >= 0; i-- {
		for cur.next[i] != nil && cur.next[i].key < key {
			cur = cur.next[i]
		}
		update[i] = cur
	}
	cur = cur.next[0]
	if cur == nil || cur.key != key {
		return
	}
	for i := 0; i <= s.level; i++ {
		if update[i].next[i] != cur {
			break
		}
		update[i].next[i] = cur.next[i]
	}
	for s.level > 0 && s.header.next[s.level] == nil {
		s.level--
	}
	s.elementCount--
}

type dumpData struct {
	Keys   []string
	Values []string
}

// Dump 序列化全部键值（对应 C++ dump_file）
func (s *SkipList) Dump() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d := dumpData{}
	for cur := s.header.next[0]; cur != nil; cur = cur.next[0] {
		d.Keys = append(d.Keys, cur.key)
		d.Values = append(d.Values, cur.value)
	}
	var buf bytes.Buffer
	err := gob.NewEncoder(&buf).Encode(d)
	return buf.Bytes(), err
}

// Load 从 Dump 恢复（对应 C++ load_file）
func (s *SkipList) Load(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	var d dumpData
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&d); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.level = 0
	s.header = &node{next: make([]*node, s.maxLevel+1)}
	s.elementCount = 0
	for i := range d.Keys {
		if i >= len(d.Values) {
			break
		}
		s.insertUnlocked(d.Keys[i], d.Values[i])
	}
	return nil
}

// Size 当前元素数量
func (s *SkipList) Size() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.elementCount
}

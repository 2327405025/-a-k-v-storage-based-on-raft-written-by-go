package common

import (
	"bytes"
	"encoding/gob"
)

const (
	ErrOK           = "OK"
	ErrNoKey        = "ErrNoKey"
	ErrWrongLeader  = "ErrWrongLeader"
)

// Op 通过 Raft 复制的状态机命令（对应 C++ util.h 中的 Op）
type Op struct {
	Operation string // Get / Put / Append
	Key       string
	Value     string
	ClientID  string
	RequestID int
}

func (o Op) Encode() ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(o); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func DecodeOp(data []byte) (Op, error) {
	var op Op
	if len(data) == 0 {
		return op, nil
	}
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&op); err != nil {
		return op, err
	}
	return op, nil
}

// ApplyMsg Raft 向 KV 层投递的消息
type ApplyMsg struct {
	CommandValid  bool
	Command       []byte
	CommandIndex  int
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

// LogEntry Raft 日志条目
type LogEntry struct {
	Command  []byte
	LogTerm  int
	LogIndex int
}

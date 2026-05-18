package raft

import (
	"bytes"
	"encoding/gob"
)

type persistState struct {
	CurrentTerm              int
	VotedFor                 int
	Logs                     []logEntry
	LastSnapshotIncludeIndex int
	LastSnapshotIncludeTerm  int
}

func (rf *Raft) persistData() []byte {
	ps := persistState{
		CurrentTerm:              rf.currentTerm,
		VotedFor:                 rf.votedFor,
		Logs:                     append([]logEntry(nil), rf.logs...),
		LastSnapshotIncludeIndex: rf.lastSnapshotIncludeIndex,
		LastSnapshotIncludeTerm:  rf.lastSnapshotIncludeTerm,
	}
	var buf bytes.Buffer
	_ = gob.NewEncoder(&buf).Encode(ps)
	return buf.Bytes()
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	var ps persistState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&ps); err != nil {
		return
	}
	rf.currentTerm = ps.CurrentTerm
	rf.votedFor = ps.VotedFor
	rf.logs = ps.Logs
	rf.lastSnapshotIncludeIndex = ps.LastSnapshotIncludeIndex
	rf.lastSnapshotIncludeTerm = ps.LastSnapshotIncludeTerm
}

func (rf *Raft) persist() {
	if rf.persister != nil {
		rf.persister.SaveRaftState(rf.persistData())
	}
}

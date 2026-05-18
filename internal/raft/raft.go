package raft

import (
	"math/rand"
	"sync"
	"time"

	"github.com/kv-storage/kv-storage-go/internal/common"
	"github.com/kv-storage/kv-storage-go/internal/config"
	"github.com/kv-storage/kv-storage-go/internal/persister"
)

type logEntry = common.LogEntry

// Peer 与其他 Raft 节点通信
type Peer interface {
	RequestVote(args *common.RequestVoteArgs, reply *common.RequestVoteReply) error
	AppendEntries(args *common.AppendEntriesArgs, reply *common.AppendEntriesReply) error
	InstallSnapshot(args *common.InstallSnapshotRequest, reply *common.InstallSnapshotResponse) error
}

type nodeRole int

const (
	follower nodeRole = iota
	candidate
	leader
)

// Raft 共识层（对应 C++ Raft 类）
type Raft struct {
	mu       sync.Mutex
	peers    []Peer
	me       int
	persister *persister.Persister

	currentTerm int
	votedFor    int
	logs        []logEntry
	commitIndex int
	lastApplied int

	nextIndex  []int
	matchIndex []int
	role       nodeRole

	applyCh chan common.ApplyMsg

	lastResetElectionTime time.Time
	lastResetHeartBeatTime time.Time

	lastSnapshotIncludeIndex int
	lastSnapshotIncludeTerm  int

	stopCh chan struct{}
}

func Make(peers []Peer, me int, pers *persister.Persister, applyCh chan common.ApplyMsg) *Raft {
	rf := &Raft{
		peers:     peers,
		me:        me,
		persister: pers,
		applyCh:   applyCh,
		role:      follower,
		stopCh:    make(chan struct{}),
	}
	n := len(peers)
	rf.nextIndex = make([]int, n)
	rf.matchIndex = make([]int, n)

	rf.mu.Lock()
	rf.readPersist(pers.ReadRaftState())
	if rf.lastSnapshotIncludeIndex > 0 {
		rf.lastApplied = rf.lastSnapshotIncludeIndex
	}
	now := time.Now()
	rf.lastResetElectionTime = now
	rf.lastResetHeartBeatTime = now
	rf.mu.Unlock()

	go rf.electionTicker()
	go rf.heartbeatTicker()
	go rf.applierTicker()
	return rf
}

func (rf *Raft) Stop() {
	close(rf.stopCh)
}

func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == leader
}

func (rf *Raft) Start(op common.Op, newIndex, newTerm *int, isLeader *bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != leader {
		*newIndex = -1
		*newTerm = -1
		*isLeader = false
		return
	}
	data, _ := op.Encode()
	entry := logEntry{
		Command:  data,
		LogTerm:  rf.currentTerm,
		LogIndex: rf.getNewCommandIndex(),
	}
	rf.logs = append(rf.logs, entry)
	rf.persist()
	*newIndex = entry.LogIndex
	*newTerm = entry.LogTerm
	*isLeader = true
}

func (rf *Raft) GetRaftStateSize() int {
	if rf.persister == nil {
		return 0
	}
	return rf.persister.RaftStateSize()
}

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.lastSnapshotIncludeIndex {
		return
	}
	// 截断日志
	cut := rf.getSlicesIndexFromLogIndex(index)
	if cut >= 0 && cut < len(rf.logs) {
		rf.logs = append([]logEntry(nil), rf.logs[cut+1:]...)
	}
	rf.lastSnapshotIncludeIndex = index
	if cut >= 0 && cut < len(rf.logs)+1 {
		// term from last included log
	}
	if index > 0 {
		// find term at index from old logs before cut - simplified: read from persister snapshot metadata
		for _, e := range rf.logs {
			if e.LogIndex == index {
				rf.lastSnapshotIncludeTerm = e.LogTerm
				break
			}
		}
	}
	if rf.persister != nil {
		rf.persister.SaveSnapshot(snapshot)
		rf.persist()
	}
	apply := common.ApplyMsg{
		SnapshotValid: true,
		Snapshot:      snapshot,
		SnapshotIndex: index,
		SnapshotTerm:  rf.lastSnapshotIncludeTerm,
	}
	go func() { rf.applyCh <- apply }()
}

func (rf *Raft) CondInstallSnapshot(lastIncludedTerm, lastIncludedIndex int, snapshot []byte) bool {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if lastIncludedIndex <= rf.commitIndex {
		return false
	}
	lastLogIndex := rf.getLastLogIndex()
	if lastIncludedIndex > lastLogIndex {
		rf.logs = nil
	} else {
		cut := rf.getSlicesIndexFromLogIndex(lastIncludedIndex)
		if cut+1 <= len(rf.logs) {
			rf.logs = append([]logEntry(nil), rf.logs[cut+1:]...)
		}
	}
	rf.lastSnapshotIncludeIndex = lastIncludedIndex
	rf.lastSnapshotIncludeTerm = lastIncludedTerm
	rf.lastApplied = lastIncludedIndex
	rf.commitIndex = lastIncludedIndex
	if rf.persister != nil {
		rf.persister.SaveSnapshot(snapshot)
		rf.persist()
	}
	return true
}

// --- RPC handlers ---

func (rf *Raft) RequestVote(args *common.RequestVoteArgs, reply *common.RequestVoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persist()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		reply.VoteGranted = false
		reply.VoteState = 2 // Expire
		return nil
	}
	if args.Term > rf.currentTerm {
		rf.role = follower
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}
	if !rf.upToDate(args.LastLogIndex, args.LastLogTerm) {
		reply.VoteGranted = false
		reply.VoteState = 1
		return nil
	}
	if rf.votedFor != -1 && rf.votedFor != args.CandidateID {
		reply.VoteGranted = false
		reply.VoteState = 1
		return nil
	}
	rf.votedFor = args.CandidateID
	rf.lastResetElectionTime = time.Now()
	reply.VoteGranted = true
	reply.VoteState = 3
	return nil
}

func (rf *Raft) AppendEntries(args *common.AppendEntriesArgs, reply *common.AppendEntriesReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persist()

	reply.AppState = 1
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		reply.Success = false
		reply.UpdateNextIndex = -100
		return nil
	}
	if args.Term > rf.currentTerm {
		rf.role = follower
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}
	rf.role = follower
	rf.lastResetElectionTime = time.Now()

	if args.PrevLogIndex > rf.getLastLogIndex() {
		reply.Success = false
		reply.UpdateNextIndex = rf.getLastLogIndex() + 1
		return nil
	}
	if args.PrevLogIndex < rf.lastSnapshotIncludeIndex {
		reply.Success = false
		reply.UpdateNextIndex = rf.lastSnapshotIncludeIndex + 1
		return nil
	}
	if !rf.matchLog(args.PrevLogIndex, args.PrevLogTerm) {
		reply.Success = false
		reply.UpdateNextIndex = args.PrevLogIndex
		for idx := args.PrevLogIndex; idx >= rf.lastSnapshotIncludeIndex; idx-- {
			if rf.getLogTermFromLogIndex(idx) != rf.getLogTermFromLogIndex(args.PrevLogIndex) {
				reply.UpdateNextIndex = idx + 1
				break
			}
		}
		return nil
	}

	for _, log := range args.Entries {
		if log.LogIndex > rf.getLastLogIndex() {
			rf.logs = append(rf.logs, log)
		} else {
			si := rf.getSlicesIndexFromLogIndex(log.LogIndex)
			if si >= 0 && si < len(rf.logs) && rf.logs[si].LogTerm != log.LogTerm {
				rf.logs[si] = log
			}
		}
	}
	if args.LeaderCommit > rf.commitIndex {
		last := rf.getLastLogIndex()
		if args.LeaderCommit < last {
			last = args.LeaderCommit
		}
		rf.commitIndex = last
	}
	reply.Success = true
	return nil
}

func (rf *Raft) InstallSnapshot(args *common.InstallSnapshotRequest, reply *common.InstallSnapshotResponse) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return nil
	}
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.role = follower
		rf.persist()
	}
	rf.role = follower
	rf.lastResetElectionTime = time.Now()
	if args.LastSnapShotIncludeIndex <= rf.lastSnapshotIncludeIndex {
		return nil
	}
	// 安装快照
	if args.LastSnapShotIncludeIndex <= rf.getLastLogIndex() {
		cut := rf.getSlicesIndexFromLogIndex(args.LastSnapShotIncludeIndex)
		if cut+1 <= len(rf.logs) {
			rf.logs = append([]logEntry(nil), rf.logs[cut+1:]...)
		}
	} else {
		rf.logs = nil
	}
	rf.lastSnapshotIncludeIndex = args.LastSnapShotIncludeIndex
	rf.lastSnapshotIncludeTerm = args.LastSnapShotIncludeTerm
	if rf.persister != nil {
		rf.persister.SaveSnapshot(args.Data)
	}
	rf.persist()

	apply := common.ApplyMsg{
		SnapshotValid: true,
		Snapshot:      append([]byte(nil), args.Data...),
		SnapshotIndex: args.LastSnapShotIncludeIndex,
		SnapshotTerm:  args.LastSnapShotIncludeTerm,
	}
	go func() { rf.applyCh <- apply }()
	return nil
}

// --- internal helpers ---

func (rf *Raft) electionTicker() {
	for {
		select {
		case <-rf.stopCh:
			return
		default:
		}
		for rf.isLeader() {
			time.Sleep(config.HeartbeatDuration())
		}
		timeout := rf.randomElectionTimeout()
		time.Sleep(timeout)
		rf.mu.Lock()
		elapsed := time.Since(rf.lastResetElectionTime)
		rf.mu.Unlock()
		if elapsed >= timeout {
			rf.doElection()
		}
	}
}

func (rf *Raft) heartbeatTicker() {
	for {
		select {
		case <-rf.stopCh:
			return
		case <-time.After(config.HeartbeatDuration()):
			if rf.isLeader() {
				rf.doHeartbeat()
			}
		}
	}
}

func (rf *Raft) applierTicker() {
	for {
		select {
		case <-rf.stopCh:
			return
		case <-time.After(config.ApplyDuration()):
			msgs := rf.collectApplyMsgs()
			for _, m := range msgs {
				rf.applyCh <- m
			}
		}
	}
}

func (rf *Raft) isLeader() bool {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.role == leader
}

func (rf *Raft) randomElectionTimeout() time.Duration {
	span := config.MaxElectionDuration() - config.MinElectionDuration()
	if span <= 0 {
		span = time.Millisecond
	}
	return config.MinElectionDuration() + time.Duration(rand.Int63n(int64(span)))
}

func (rf *Raft) doElection() {
	rf.mu.Lock()
	if rf.role == leader {
		rf.mu.Unlock()
		return
	}
	rf.role = candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	term := rf.currentTerm
	me := rf.me
	lastIdx, lastTerm := rf.getLastLogIndexAndTerm()
	rf.lastResetElectionTime = time.Now()
	rf.persist()
	peers := rf.peers
	n := len(peers)
	rf.mu.Unlock()

	votes := 1
	var voteMu sync.Mutex
	for i := 0; i < n; i++ {
		if i == me {
			continue
		}
		go func(server int) {
			args := &common.RequestVoteArgs{
				Term:         term,
				CandidateID:  me,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			}
			reply := &common.RequestVoteReply{}
			if peers[server] == nil {
				return
			}
			if err := peers[server].RequestVote(args, reply); err != nil {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if reply.Term > rf.currentTerm {
				rf.role = follower
				rf.currentTerm = reply.Term
				rf.votedFor = -1
				rf.persist()
				return
			}
			if reply.Term != rf.currentTerm || rf.role != candidate {
				return
			}
			if reply.VoteGranted {
				voteMu.Lock()
				votes++
				if votes > n/2 && rf.role == candidate {
					rf.becomeLeader()
				}
				voteMu.Unlock()
			}
		}(i)
	}
}

func (rf *Raft) becomeLeader() {
	rf.role = leader
	for i := range rf.nextIndex {
		rf.nextIndex[i] = rf.getLastLogIndex() + 1
		rf.matchIndex[i] = 0
	}
	rf.lastResetHeartBeatTime = time.Now()
	go rf.doHeartbeat()
}

func (rf *Raft) doHeartbeat() {
	rf.mu.Lock()
	if rf.role != leader {
		rf.mu.Unlock()
		return
	}
	term := rf.currentTerm
	me := rf.me
	commit := rf.commitIndex
	peers := rf.peers
	n := len(peers)
	// copy nextIndex
	next := append([]int(nil), rf.nextIndex...)
	lastSnap := rf.lastSnapshotIncludeIndex
	logs := append([]logEntry(nil), rf.logs...)
	rf.lastResetHeartBeatTime = time.Now()
	rf.mu.Unlock()

	for i := 0; i < n; i++ {
		if i == me {
			continue
		}
		go func(server int) {
			rf.mu.Lock()
			if rf.role != leader {
				rf.mu.Unlock()
				return
			}
			ni := next[server]
			if ni <= lastSnap {
				rf.mu.Unlock()
				rf.leaderSendSnapshot(server)
				return
			}
			prevIdx, prevTerm := rf.getPrevLogInfo(server)
			var entries []logEntry
			if prevIdx != lastSnap {
				start := rf.getSlicesIndexFromLogIndex(prevIdx) + 1
				if start >= 0 && start < len(logs) {
					entries = append([]logEntry(nil), logs[start:]...)
				}
			} else {
				entries = append([]logEntry(nil), logs...)
			}
			rf.mu.Unlock()

			args := &common.AppendEntriesArgs{
				Term:         term,
				LeaderID:     me,
				PrevLogIndex: prevIdx,
				PrevLogTerm:  prevTerm,
				Entries:      entries,
				LeaderCommit: commit,
			}
			reply := &common.AppendEntriesReply{}
			if peers[server] == nil {
				return
			}
			if err := peers[server].AppendEntries(args, reply); err != nil {
				return
			}
			rf.handleAppendReply(server, args, reply)
		}(i)
	}
}

func (rf *Raft) handleAppendReply(server int, args *common.AppendEntriesArgs, reply *common.AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.role = follower
		rf.currentTerm = reply.Term
		rf.votedFor = -1
		rf.persist()
		return
	}
	if rf.role != leader || args.Term != rf.currentTerm {
		return
	}
	if !reply.Success {
		if reply.UpdateNextIndex > 0 {
			rf.nextIndex[server] = reply.UpdateNextIndex
		}
		return
	}
	if len(args.Entries) > 0 {
		rf.nextIndex[server] = args.Entries[len(args.Entries)-1].LogIndex + 1
		rf.matchIndex[server] = rf.nextIndex[server] - 1
	} else {
		rf.nextIndex[server] = args.PrevLogIndex + 1
		rf.matchIndex[server] = args.PrevLogIndex
	}
	rf.leaderUpdateCommitIndex()
}

func (rf *Raft) leaderUpdateCommitIndex() {
	for idx := rf.getLastLogIndex(); idx > rf.commitIndex; idx-- {
		if rf.getLogTermFromLogIndex(idx) != rf.currentTerm {
			continue
		}
		count := 1
		for i := range rf.peers {
			if i == rf.me {
				continue
			}
			if rf.matchIndex[i] >= idx {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = idx
			break
		}
	}
}

func (rf *Raft) leaderSendSnapshot(server int) {
	rf.mu.Lock()
	if rf.role != leader || rf.persister == nil {
		rf.mu.Unlock()
		return
	}
	data := rf.persister.ReadSnapshot()
	args := &common.InstallSnapshotRequest{
		LeaderID:                 rf.me,
		Term:                     rf.currentTerm,
		LastSnapShotIncludeIndex: rf.lastSnapshotIncludeIndex,
		LastSnapShotIncludeTerm:  rf.lastSnapshotIncludeTerm,
		Data:                     data,
	}
	peer := rf.peers[server]
	rf.mu.Unlock()
	if peer == nil || len(data) == 0 {
		return
	}
	reply := &common.InstallSnapshotResponse{}
	_ = peer.InstallSnapshot(args, reply)
}

func (rf *Raft) collectApplyMsgs() []common.ApplyMsg {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	var out []common.ApplyMsg
	for rf.lastApplied < rf.commitIndex {
		rf.lastApplied++
		si := rf.getSlicesIndexFromLogIndex(rf.lastApplied)
		if si < 0 || si >= len(rf.logs) {
			continue
		}
		out = append(out, common.ApplyMsg{
			CommandValid: true,
			Command:      append([]byte(nil), rf.logs[si].Command...),
			CommandIndex: rf.lastApplied,
		})
	}
	return out
}

func (rf *Raft) getNewCommandIndex() int {
	return rf.getLastLogIndex() + 1
}

func (rf *Raft) getLastLogIndexAndTerm() (int, int) {
	if len(rf.logs) == 0 {
		return rf.lastSnapshotIncludeIndex, rf.lastSnapshotIncludeTerm
	}
	last := rf.logs[len(rf.logs)-1]
	return last.LogIndex, last.LogTerm
}

func (rf *Raft) getLastLogIndex() int {
	idx, _ := rf.getLastLogIndexAndTerm()
	return idx
}

func (rf *Raft) getLastLogTerm() int {
	_, term := rf.getLastLogIndexAndTerm()
	return term
}

func (rf *Raft) getLogTermFromLogIndex(logIndex int) int {
	if logIndex == rf.lastSnapshotIncludeIndex {
		return rf.lastSnapshotIncludeTerm
	}
	si := rf.getSlicesIndexFromLogIndex(logIndex)
	if si < 0 || si >= len(rf.logs) {
		return 0
	}
	return rf.logs[si].LogTerm
}

func (rf *Raft) getSlicesIndexFromLogIndex(logIndex int) int {
	return logIndex - rf.lastSnapshotIncludeIndex - 1
}

func (rf *Raft) matchLog(logIndex, logTerm int) bool {
	if logIndex == rf.lastSnapshotIncludeIndex {
		return logTerm == rf.lastSnapshotIncludeTerm
	}
	if logIndex > rf.getLastLogIndex() || logIndex <= rf.lastSnapshotIncludeIndex {
		return false
	}
	return rf.getLogTermFromLogIndex(logIndex) == logTerm
}

func (rf *Raft) upToDate(index, term int) bool {
	lastIdx, lastTerm := rf.getLastLogIndexAndTerm()
	return term > lastTerm || (term == lastTerm && index >= lastIdx)
}

func (rf *Raft) getPrevLogInfo(server int) (int, int) {
	if rf.nextIndex[server] == rf.lastSnapshotIncludeIndex+1 {
		return rf.lastSnapshotIncludeIndex, rf.lastSnapshotIncludeTerm
	}
	prev := rf.nextIndex[server] - 1
	return prev, rf.getLogTermFromLogIndex(prev)
}

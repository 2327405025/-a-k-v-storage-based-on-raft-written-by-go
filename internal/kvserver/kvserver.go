package kvserver

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/kv-storage/kv-storage-go/internal/common"
	"github.com/kv-storage/kv-storage-go/internal/config"
	nodecfg "github.com/kv-storage/kv-storage-go/internal/config"
	"github.com/kv-storage/kv-storage-go/internal/persister"
	"github.com/kv-storage/kv-storage-go/internal/raft"
	"github.com/kv-storage/kv-storage-go/internal/rpc"
)

type raftNode interface {
	Start(op common.Op, newIndex, newTerm *int, isLeader *bool)
	GetState() (term int, isLeader bool)
	GetRaftStateSize() int
	Snapshot(index int, snapshot []byte)
	CondInstallSnapshot(lastIncludedTerm, lastIncludedIndex int, snapshot []byte) bool
}

// Server KV + Raft 协调层（对应 C++ KvServer）
type Server struct {
	mu           sync.Mutex
	me           int
	raft         raftNode
	applyCh      chan common.ApplyMsg
	maxRaftState int
	store        *Store
	lastRequest  map[string]int
	waitApply    map[int]chan common.Op
	lastSnapIdx  int
}

type snapState struct {
	SkipListDump []byte
	LastRequest  map[string]int
}

func New(me, maxRaftState int, rf raftNode, applyCh chan common.ApplyMsg) *Server {
	return &Server{
		me:           me,
		raft:         rf,
		applyCh:      applyCh,
		maxRaftState: maxRaftState,
		store:        NewStore(),
		lastRequest:  make(map[string]int),
		waitApply:    make(map[int]chan common.Op),
	}
}

// StartClusterNode 启动单个集群节点（对应 KvServer 构造函数 + fork 子进程逻辑）
func StartClusterNode(me, maxRaftState int, configFile, dataDir string, port int) error {
	nodes, err := nodecfg.LoadNodes(configFile)
	if err != nil {
		return err
	}
	if me < 0 || me >= len(nodes) {
		return fmt.Errorf("invalid node id %d", me)
	}

	applyCh := make(chan common.ApplyMsg, 256)
	pers := persister.New(me, dataDir)
	srv := New(me, maxRaftState, nil, applyCh)

	raftRPC := &rpc.RaftRPC{}
	kvRPC := &rpc.KVRPC{KV: srv}

	host := nodes[me].IP
	_, _, err = rpc.Serve(host, port, raftRPC, kvRPC)
	if err != nil {
		return err
	}
	log.Printf("[node %d] RPC listening on %s:%d", me, host, port)

	log.Printf("[node %d] waiting %ds for all nodes to start RPC...", me, config.StartupWaitSeconds)
	time.Sleep(time.Duration(config.StartupWaitSeconds) * time.Second)

	peers := make([]raft.Peer, len(nodes))
	for i, n := range nodes {
		if i == me {
			continue
		}
		peers[i] = &rpc.RaftPeer{Client: rpc.NewClient(n.IP, n.Port)}
		log.Printf("[node %d] connected peer %d at %s:%d", me, i, n.IP, n.Port)
	}

	rf := raft.Make(peers, me, pers, applyCh)
	srv.raft = rf
	raftRPC.Raft = rf

	if snap := pers.ReadSnapshot(); len(snap) > 0 {
		srv.installSnapshot(snap)
	}

	go srv.readApplyLoop()
	select {}
}

func (s *Server) Get(args *common.GetArgs, reply *common.GetReply) error {
	op := common.Op{
		Operation: "Get",
		Key:       args.Key,
		ClientID:  args.ClientID,
		RequestID: args.RequestID,
	}
	var idx, term int
	var isLeader bool
	s.raft.Start(op, &idx, &term, &isLeader)
	if !isLeader {
		reply.Err = common.ErrWrongLeader
		return nil
	}
	ch := s.registerWait(idx)
	committed, ok := s.waitOp(ch)
	s.removeWait(idx)
	if !ok {
		if s.ifDuplicate(op.ClientID, op.RequestID) {
			if v, exist := s.store.Get(op.Key); exist {
				reply.Err, reply.Value = common.ErrOK, v
			} else {
				reply.Err = common.ErrNoKey
			}
			return nil
		}
		reply.Err = common.ErrWrongLeader
		return nil
	}
	if committed.ClientID != op.ClientID || committed.RequestID != op.RequestID {
		reply.Err = common.ErrWrongLeader
		return nil
	}
	if v, exist := s.store.Get(op.Key); exist {
		reply.Err, reply.Value = common.ErrOK, v
	} else {
		reply.Err = common.ErrNoKey
	}
	return nil
}

func (s *Server) PutAppend(args *common.PutAppendArgs, reply *common.PutAppendReply) error {
	op := common.Op{
		Operation: args.Op,
		Key:       args.Key,
		Value:     args.Value,
		ClientID:  args.ClientID,
		RequestID: args.RequestID,
	}
	var idx, term int
	var isLeader bool
	s.raft.Start(op, &idx, &term, &isLeader)
	if !isLeader {
		reply.Err = common.ErrWrongLeader
		return nil
	}
	ch := s.registerWait(idx)
	committed, ok := s.waitOp(ch)
	s.removeWait(idx)
	if !ok {
		if s.ifDuplicate(op.ClientID, op.RequestID) {
			reply.Err = common.ErrOK
			return nil
		}
		reply.Err = common.ErrWrongLeader
		return nil
	}
	if committed.ClientID == op.ClientID && committed.RequestID == op.RequestID {
		reply.Err = common.ErrOK
	} else {
		reply.Err = common.ErrWrongLeader
	}
	return nil
}

func (s *Server) readApplyLoop() {
	for msg := range s.applyCh {
		if msg.CommandValid {
			s.onCommand(msg)
		}
		if msg.SnapshotValid {
			s.onSnapshot(msg)
		}
	}
}

func (s *Server) onCommand(msg common.ApplyMsg) {
	op, err := common.DecodeOp(msg.Command)
	if err != nil {
		return
	}
	if msg.CommandIndex <= s.lastSnapIdx {
		return
	}
	if !s.ifDuplicate(op.ClientID, op.RequestID) {
		switch op.Operation {
		case "Put":
			s.store.Put(op.Key, op.Value)
		case "Append":
			s.store.Append(op.Key, op.Value)
		}
		s.mu.Lock()
		s.lastRequest[op.ClientID] = op.RequestID
		s.mu.Unlock()
	}
	if s.maxRaftState > 0 {
		s.maybeSnapshot(msg.CommandIndex)
	}
	s.notifyWait(op, msg.CommandIndex)
}

func (s *Server) onSnapshot(msg common.ApplyMsg) {
	if rf, ok := s.raft.(interface {
		CondInstallSnapshot(int, int, []byte) bool
	}); ok {
		if rf.CondInstallSnapshot(msg.SnapshotTerm, msg.SnapshotIndex, msg.Snapshot) {
			s.installSnapshot(msg.Snapshot)
			s.lastSnapIdx = msg.SnapshotIndex
		}
	}
}

func (s *Server) maybeSnapshot(raftIndex int) {
	if s.raft.GetRaftStateSize() <= s.maxRaftState/10 {
		return
	}
	s.raft.Snapshot(raftIndex, s.makeSnapshot())
}

func (s *Server) makeSnapshot() []byte {
	s.mu.Lock()
	dump, _ := s.store.Dump()
	st := snapState{
		SkipListDump: dump,
		LastRequest:  copyMap(s.lastRequest),
	}
	s.mu.Unlock()
	var buf bytes.Buffer
	_ = gob.NewEncoder(&buf).Encode(st)
	return buf.Bytes()
}

func (s *Server) installSnapshot(data []byte) {
	if len(data) == 0 {
		return
	}
	var st snapState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&st); err != nil {
		return
	}
	_ = s.store.Load(st.SkipListDump)
	s.mu.Lock()
	s.lastRequest = st.LastRequest
	s.mu.Unlock()
}

func (s *Server) ifDuplicate(clientID string, requestID int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	last, ok := s.lastRequest[clientID]
	if !ok {
		return false
	}
	return requestID <= last
}

func (s *Server) registerWait(idx int) chan common.Op {
	ch := make(chan common.Op, 1)
	s.mu.Lock()
	s.waitApply[idx] = ch
	s.mu.Unlock()
	return ch
}

func (s *Server) removeWait(idx int) {
	s.mu.Lock()
	delete(s.waitApply, idx)
	s.mu.Unlock()
}

func (s *Server) waitOp(ch chan common.Op) (common.Op, bool) {
	select {
	case got := <-ch:
		return got, true
	case <-time.After(config.ConsensusDuration()):
		return common.Op{}, false
	}
}

func (s *Server) notifyWait(op common.Op, idx int) {
	s.mu.Lock()
	ch, ok := s.waitApply[idx]
	s.mu.Unlock()
	if ok {
		select {
		case ch <- op:
		default:
		}
	}
}

func copyMap(m map[string]int) map[string]int {
	out := make(map[string]int, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

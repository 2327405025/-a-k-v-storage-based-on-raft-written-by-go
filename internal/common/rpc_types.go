package common

// Raft / KV RPC 消息体（字段与 C++ 仓库中 raftRPC.proto、kvServerRPC.proto 一致；
// 传输层使用 Go net/rpc + gob，无需安装 protoc 或额外插件）

// Raft RPC 消息

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term            int
	Success         bool
	UpdateNextIndex int
	AppState        int
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
	VoteState   int
}

type InstallSnapshotRequest struct {
	LeaderID                 int
	Term                     int
	LastSnapShotIncludeIndex int
	LastSnapShotIncludeTerm  int
	Data                     []byte
}

type InstallSnapshotResponse struct {
	Term int
}

// KV RPC 消息（对应 kvServerRPC.proto）

type GetArgs struct {
	Key       string
	ClientID  string
	RequestID int
}

type GetReply struct {
	Err   string
	Value string
}

type PutAppendArgs struct {
	Key       string
	Value     string
	Op        string
	ClientID  string
	RequestID int
}

type PutAppendReply struct {
	Err string
}

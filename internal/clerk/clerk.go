package clerk

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"

	"github.com/kv-storage/kv-storage-go/internal/common"
	"github.com/kv-storage/kv-storage-go/internal/config"
	"github.com/kv-storage/kv-storage-go/internal/rpc"
)

// Clerk 客户端（对应 C++ Clerk）
type Clerk struct {
	servers         []*rpc.KVPeer
	clientID        string
	requestID       int
	recentLeaderID  int
}

func New() *Clerk {
	return &Clerk{
		clientID:       randomClientID(),
		recentLeaderID: 0,
	}
}

func (ck *Clerk) Init(configFile string) error {
	nodes, err := config.LoadNodes(configFile)
	if err != nil {
		return err
	}
	ck.servers = make([]*rpc.KVPeer, 0, len(nodes))
	for _, n := range nodes {
		ck.servers = append(ck.servers, &rpc.KVPeer{Client: rpc.NewClient(n.IP, n.Port)})
	}
	return nil
}

func (ck *Clerk) Get(key string) string {
	ck.requestID++
	reqID := ck.requestID
	server := ck.recentLeaderID
	args := &common.GetArgs{
		Key:       key,
		ClientID:  ck.clientID,
		RequestID: reqID,
	}
	for {
		reply := &common.GetReply{}
		err := ck.servers[server].Get(args, reply)
		if err != nil || reply.Err == common.ErrWrongLeader {
			server = (server + 1) % len(ck.servers)
			continue
		}
		if reply.Err == common.ErrNoKey {
			return ""
		}
		if reply.Err == common.ErrOK {
			ck.recentLeaderID = server
			return reply.Value
		}
	}
}

func (ck *Clerk) Put(key, value string) {
	ck.putAppend(key, value, "Put")
}

func (ck *Clerk) Append(key, value string) {
	ck.putAppend(key, value, "Append")
}

func (ck *Clerk) putAppend(key, value, op string) {
	ck.requestID++
	reqID := ck.requestID
	server := ck.recentLeaderID
	for {
		args := &common.PutAppendArgs{
			Key:       key,
			Value:     value,
			Op:        op,
			ClientID:  ck.clientID,
			RequestID: reqID,
		}
		reply := &common.PutAppendReply{}
		err := ck.servers[server].PutAppend(args, reply)
		if err != nil || reply.Err == common.ErrWrongLeader {
			server = (server + 1) % len(ck.servers)
			continue
		}
		if reply.Err == common.ErrOK {
			ck.recentLeaderID = server
			return
		}
	}
}

func randomClientID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Close 关闭所有连接
func (ck *Clerk) Close() {
	for _, s := range ck.servers {
		if s != nil && s.Client != nil {
			s.Close()
		}
	}
}

// MustInit 初始化并在失败时 panic（便于示例程序）
func MustInit(configFile string) *Clerk {
	ck := New()
	if err := ck.Init(configFile); err != nil {
		panic(fmt.Sprintf("clerk init: %v", err))
	}
	return ck
}

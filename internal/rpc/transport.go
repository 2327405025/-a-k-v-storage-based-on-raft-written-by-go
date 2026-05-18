package rpc

import (
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"

	"github.com/kv-storage/kv-storage-go/internal/common"
)

// Client 到远端节点的 RPC 客户端
type Client struct {
	mu   sync.Mutex
	addr string
	cli  *rpc.Client
}

func NewClient(host string, port int) *Client {
	return &Client{addr: fmt.Sprintf("%s:%d", host, port)}
}

func (c *Client) call(serviceMethod string, args, reply any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cli == nil {
		conn, err := net.DialTimeout("tcp", c.addr, 3*time.Second)
		if err != nil {
			return err
		}
		c.cli = rpc.NewClient(conn)
	}
	return c.cli.Call(serviceMethod, args, reply)
}

func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cli != nil {
		_ = c.cli.Close()
		c.cli = nil
	}
}

type RaftPeer struct{ *Client }

func (p *RaftPeer) RequestVote(args *common.RequestVoteArgs, reply *common.RequestVoteReply) error {
	return p.call("RaftRPC.RequestVote", args, reply)
}

func (p *RaftPeer) AppendEntries(args *common.AppendEntriesArgs, reply *common.AppendEntriesReply) error {
	return p.call("RaftRPC.AppendEntries", args, reply)
}

func (p *RaftPeer) InstallSnapshot(args *common.InstallSnapshotRequest, reply *common.InstallSnapshotResponse) error {
	return p.call("RaftRPC.InstallSnapshot", args, reply)
}

type KVPeer struct{ *Client }

func (p *KVPeer) Get(args *common.GetArgs, reply *common.GetReply) error {
	return p.call("KVRPC.Get", args, reply)
}

func (p *KVPeer) PutAppend(args *common.PutAppendArgs, reply *common.PutAppendReply) error {
	return p.call("KVRPC.PutAppend", args, reply)
}

// RaftRPC 注册到 net/rpc 的 Raft 服务
type RaftRPC struct {
	Raft interface {
		RequestVote(*common.RequestVoteArgs, *common.RequestVoteReply) error
		AppendEntries(*common.AppendEntriesArgs, *common.AppendEntriesReply) error
		InstallSnapshot(*common.InstallSnapshotRequest, *common.InstallSnapshotResponse) error
	}
}

func (s *RaftRPC) RequestVote(args *common.RequestVoteArgs, reply *common.RequestVoteReply) error {
	return s.Raft.RequestVote(args, reply)
}

func (s *RaftRPC) AppendEntries(args *common.AppendEntriesArgs, reply *common.AppendEntriesReply) error {
	return s.Raft.AppendEntries(args, reply)
}

func (s *RaftRPC) InstallSnapshot(args *common.InstallSnapshotRequest, reply *common.InstallSnapshotResponse) error {
	return s.Raft.InstallSnapshot(args, reply)
}

// KVRPC 注册到 net/rpc 的 KV 服务
type KVRPC struct {
	KV interface {
		Get(*common.GetArgs, *common.GetReply) error
		PutAppend(*common.PutAppendArgs, *common.PutAppendReply) error
	}
}

func (s *KVRPC) Get(args *common.GetArgs, reply *common.GetReply) error {
	return s.KV.Get(args, reply)
}

func (s *KVRPC) PutAppend(args *common.PutAppendArgs, reply *common.PutAppendReply) error {
	return s.KV.PutAppend(args, reply)
}

// Serve 在同一端口暴露 Raft 与 KV 两个 RPC 服务
func Serve(host string, port int, raftSvc *RaftRPC, kvSvc *KVRPC) (*rpc.Server, net.Listener, error) {
	server := rpc.NewServer()
	if err := server.RegisterName("RaftRPC", raftSvc); err != nil {
		return nil, nil, err
	}
	if err := server.RegisterName("KVRPC", kvSvc); err != nil {
		return nil, nil, err
	}
	ln, err := net.Listen("tcp", fmt.Sprintf("%s:%d", host, port))
	if err != nil {
		return nil, nil, err
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(conn)
		}
	}()
	return server, ln, nil
}

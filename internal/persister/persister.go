package persister

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// Persister 持久化 Raft 状态与快照（对应 C++ Persister）
type Persister struct {
	mu       sync.Mutex
	me       int
	dataDir  string
	raftFile string
	snapFile string
}

func New(me int, dataDir string) *Persister {
	dir := filepath.Join(dataDir, fmt.Sprintf("node%d", me))
	_ = os.MkdirAll(dir, 0o755)
	return &Persister{
		me:       me,
		dataDir:  dir,
		raftFile: filepath.Join(dir, "raftstate.dat"),
		snapFile: filepath.Join(dir, "snapshot.dat"),
	}
}

func (p *Persister) SaveRaftState(data []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	_ = os.WriteFile(p.raftFile, data, 0o644)
}

func (p *Persister) ReadRaftState() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	b, err := os.ReadFile(p.raftFile)
	if err != nil {
		return nil
	}
	return b
}

func (p *Persister) SaveSnapshot(data []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	_ = os.WriteFile(p.snapFile, data, 0o644)
}

func (p *Persister) ReadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	b, err := os.ReadFile(p.snapFile)
	if err != nil {
		return nil
	}
	return b
}

func (p *Persister) RaftStateSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	fi, err := os.Stat(p.raftFile)
	if err != nil {
		return 0
	}
	return int(fi.Size())
}

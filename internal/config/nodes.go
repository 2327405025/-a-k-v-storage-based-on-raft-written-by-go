package config

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// NodeAddr 节点地址，配置文件格式与 C++ MprpcConfig 一致：
// node0ip=127.0.0.1
// node0port=10000
type NodeAddr struct {
	IP   string
	Port int
}

func LoadNodes(path string) ([]NodeAddr, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	kv := make(map[string]string)
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}
		kv[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}

	var nodes []NodeAddr
	for i := 0; ; i++ {
		ipKey := fmt.Sprintf("node%dip", i)
		portKey := fmt.Sprintf("node%dport", i)
		ip, ok := kv[ipKey]
		if !ok || ip == "" {
			break
		}
		portStr, ok := kv[portKey]
		if !ok {
			return nil, fmt.Errorf("missing %s", portKey)
		}
		port, err := strconv.Atoi(portStr)
		if err != nil {
			return nil, fmt.Errorf("invalid %s: %w", portKey, err)
		}
		nodes = append(nodes, NodeAddr{IP: ip, Port: port})
	}
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no nodes in config %s", path)
	}
	return nodes, nil
}

func WriteNodes(path string, nodes []NodeAddr) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	for i, n := range nodes {
		if _, err := fmt.Fprintf(f, "node%dip=%s\nnode%dport=%d\n", i, n.IP, i, n.Port); err != nil {
			return err
		}
	}
	return nil
}

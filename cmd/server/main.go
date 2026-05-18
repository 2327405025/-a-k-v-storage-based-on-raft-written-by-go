package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"time"

	nodecfg "github.com/kv-storage/kv-storage-go/internal/config"
	"github.com/kv-storage/kv-storage-go/internal/kvserver"
)

func main() {
	var (
		nodeID     = flag.Int("id", -1, "本节点在集群中的编号，从 0 开始")
		nodeNum    = flag.Int("n", 0, "集群节点总数（仅 bootstrap 模式使用）")
		configFile = flag.String("f", "cluster.conf", "节点配置文件路径")
		dataDir    = flag.String("data", "data", "持久化数据目录")
		basePort   = flag.Int("port", 0, "起始端口；为 0 时随机选取 10000-29999")
		maxRaft    = flag.Int("maxraftstate", 500, "触发快照的 Raft 状态大小阈值（字节量级参考 C++ 版）")
		bootstrap  = flag.Bool("bootstrap", false, "生成配置文件并打印各节点启动命令")
	)
	flag.Parse()

	if *bootstrap {
		if *nodeNum <= 0 {
			fmt.Fprintln(os.Stderr, "bootstrap 模式需要 -n <节点数>")
			os.Exit(1)
		}
		if err := runBootstrap(*nodeNum, *configFile, *basePort); err != nil {
			log.Fatal(err)
		}
		return
	}

	if *nodeID < 0 {
		fmt.Fprintln(os.Stderr, "用法: server -id <节点编号> -f <配置文件>")
		fmt.Fprintln(os.Stderr, "或:   server -bootstrap -n <节点数> -f <配置文件>")
		flag.PrintDefaults()
		os.Exit(1)
	}

	nodes, err := nodecfg.LoadNodes(*configFile)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	if *nodeID >= len(nodes) {
		log.Fatalf("node id %d out of range (have %d nodes)", *nodeID, len(nodes))
	}
	port := nodes[*nodeID].Port
	log.Printf("starting kv node %d on port %d", *nodeID, port)
	if err := kvserver.StartClusterNode(*nodeID, *maxRaft, *configFile, *dataDir, port); err != nil {
		log.Fatal(err)
	}
}

func runBootstrap(n int, configFile string, basePort int) error {
	if basePort == 0 {
		rand.Seed(time.Now().UnixNano())
		basePort = rand.Intn(20000) + 10000
	}
	nodes := make([]nodecfg.NodeAddr, n)
	for i := 0; i < n; i++ {
		nodes[i] = nodecfg.NodeAddr{IP: "127.0.0.1", Port: basePort + i}
	}
	if err := nodecfg.WriteNodes(configFile, nodes); err != nil {
		return err
	}
	fmt.Printf("已生成配置文件: %s\n\n", configFile)
	fmt.Println("请在不同终端分别执行（Windows PowerShell 示例）：")
	for i := 0; i < n; i++ {
		fmt.Printf("  go run ./cmd/server -id %d -f %s\n", i, configFile)
	}
	fmt.Println("\n客户端示例：")
	fmt.Printf("  go run ./cmd/client -f %s\n", configFile)
	return nil
}

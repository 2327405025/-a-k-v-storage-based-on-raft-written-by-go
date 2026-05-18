package main

import (
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/kv-storage/kv-storage-go/internal/clerk"
)

func main() {
	configFile := flag.String("f", "cluster.conf", "节点配置文件")
	count := flag.Int("c", 10, "循环 Put/Get 次数")
	key := flag.String("key", "x", "测试键名")
	flag.Parse()

	ck := clerk.MustInit(*configFile)
	defer ck.Close()

	for i := *count; i > 0; i-- {
		val := fmt.Sprintf("%d", i)
		ck.Put(*key, val)
		got := ck.Get(*key)
		fmt.Printf("Put(%s,%s) -> Get = %s\n", *key, val, got)
	}
	log.Println("done")
	if got := ck.Get(*key); got == "" {
		os.Exit(1)
	}
}

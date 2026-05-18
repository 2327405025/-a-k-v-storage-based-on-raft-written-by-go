# kv-storage-go

基于 [KVstorageBaseRaft-cpp](../KVstorageBaseRaft-cpp-main) 的 Go 重写：Raft 共识 + 分布式 KV。

## 与 C++ 版对应关系

| 模块 | C++ | Go |
|------|-----|-----|
| 共识 | `Raft` | `internal/raft` |
| KV 状态机 | `KvServer` + 跳表 | `internal/kvserver` + `internal/skiplist` |
| 客户端 | `Clerk` | `internal/clerk` |
| 节点通信 | Protobuf + mprpc | **Go `net/rpc`**（结构体字段对齐 proto，**不需要** protoc） |
| 配置 | `node0ip` / `node0port` | 相同格式的 `cluster.conf` |

## 环境要求

- Go 1.22+
- 无需 protoc、无需 gRPC 插件

## 快速启动（3 节点）

在项目根目录 `kv-storage-go` 下：

```powershell
# 1. 生成集群配置
go run ./cmd/server -bootstrap -n 3 -f cluster.conf -port 12000

# 2. 开 3 个终端，分别启动节点
go run ./cmd/server -id 0 -f cluster.conf
go run ./cmd/server -id 1 -f cluster.conf
go run ./cmd/server -id 2 -f cluster.conf

# 3. 等约 6 秒集群就绪后，运行客户端
go run ./cmd/client -f cluster.conf -c 20 -key x
```

## 命令说明

**服务端**

```text
go run ./cmd/server -bootstrap -n <节点数> -f <配置文件> [-port 起始端口]
go run ./cmd/server -id <节点编号> -f <配置文件> [-data 数据目录] [-maxraftstate 500]
```

**客户端**

```text
go run ./cmd/client -f <配置文件> [-c 循环次数] [-key 键名]
```

## 配置文件示例

`cluster.conf`（由 `-bootstrap` 生成或手写）：

```ini
node0ip=127.0.0.1
node0port=12000
node1ip=127.0.0.1
node1port=12001
node2ip=127.0.0.1
node2port=12002
```

## 数据目录

各节点持久化在 `data/node<id>/`（Raft 状态、快照）。

## 构建

```powershell
go build -o bin/server ./cmd/server
go build -o bin/client ./cmd/client
```

## 说明

- **跳表**：`internal/skiplist`，默认 6 层，对应 C++ `SkipList`。
- **RPC**：使用标准库 `net/rpc`，消息定义见 `internal/common/rpc_types.go`，与 C++ proto 字段一致，避免本机安装 protobuf 工具链。
- 若需与 C++ 节点**二进制互通**，需单独做 gRPC 适配；当前 Go 集群仅 Go 节点互通。

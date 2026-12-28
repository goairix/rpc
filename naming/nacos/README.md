# github.com/goairix/rpc/naming/nacos

基于 Nacos（支持 Nacos 2.x / 3.x，临时实例心跳 + Subscribe 推送）的 `github.com/goairix/rpc` 服务注册与发现子模块。

## 安装

```bash
go get github.com/goairix/rpc/naming/nacos
```

## 快速开始

```go
backend, err := nacos.New(nacos.Config{
    Servers:     []nacos.ServerAddr{{Host: "127.0.0.1", Port: 8848}},
    NamespaceID: "public",
    GroupName:   "DEFAULT_GROUP",
})
if err != nil {
    log.Fatal(err)
}
defer backend.Close()

// 服务端注册
srv, err := rpc.NewServer(
    rpc.WithAddress(":9000"),
    rpc.WithRegistry(backend),
)

// 客户端发现
cli, err := rpc.NewClient(
    rpc.WithInsecure(), // 生产环境请改用 rpc.WithTLS(creds)
    rpc.WithDiscovery(backend),
)
```

## 特性

- 同时实现 `naming.Registrar` 与 `naming.Discovery`；
- 缺省自动隔离 SDK 临时日志/缓存目录并在 `Close()` 时清理，不污染工作目录；
- 发现端结合 `Subscribe` 实时推送与 `SelectInstances` 初始快照，自动处理实例全下线摘除。

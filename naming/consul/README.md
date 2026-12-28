# github.com/goairix/rpc/naming/consul

基于 HashiCorp Consul（TTL Check 心跳 + Health Blocking Query）的 `github.com/goairix/rpc` 服务注册与发现子模块。

## 安装

```bash
go get github.com/goairix/rpc/naming/consul
```

## 快速开始

```go
backend, err := consul.New(consul.Config{
    Address:  "127.0.0.1:8500",
    TTL:      10 * time.Second,
    WaitTime: 30 * time.Second,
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
- 注册端自动维护 TTL Check 心跳并在优雅停机时注销实例；
- 发现端基于 Consul Health Blocking Query 长轮询实时感知健康实例变化（默认仅返回 `PassingOnly` 实例）。

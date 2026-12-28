# github.com/goairix/rpc/naming/registry

将 `github.com/goairix/registry` 适配为 `github.com/goairix/rpc/naming` 接口的薄适配器子模块（要求 Go 1.26.11+）。

## 安装

```bash
go get github.com/goairix/rpc/naming/registry
```

## 快速开始

```go
registrar := registry.NewRegistrar(baseRegistrar, "prod")
discovery := registry.NewDiscovery(baseDiscovery, "prod")

srv, err := rpc.NewServer(
    rpc.WithAddress(":9000"),
    rpc.WithRegistry(registrar),
)

cli, err := rpc.NewClient(
    rpc.WithInsecure(), // 生产环境请改用 rpc.WithTLS(creds)
    rpc.WithDiscovery(discovery),
)
```

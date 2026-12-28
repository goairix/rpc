# github.com/goairix/rpc/naming/registry

将 `github.com/goairix/registry` 适配为 `github.com/goairix/rpc/naming` 接口的薄适配器子模块（要求 Go 1.26.11+）。

## 定位与适用场景

- 本模块**不含任何注册中心驱动**，仅负责接口与实例模型转换（固定映射到 `registry.GRPC` 协议）。
- **何时使用**：当同进程同时承载 HTTP 与 gRPC 服务，或网关、`goairix/cli` 与微服务已统一使用 `github.com/goairix/registry` 底座、希望复用同一条注册中心连接时使用。
- **何时不需要**：若项目直接使用 `naming/etcd`、`naming/consul`、`naming/nacos`、`naming/k8s` 或 `dns:///`，无需引入本模块。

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

## 互通与使用说明

- **与 `naming/etcd` 双向互通**：搭配 `goairix/registry/backend/etcd` 时，在相同 `namespace` 下与 `github.com/goairix/rpc/naming/etcd` 共享 `/<namespace>/<serviceName>/<instanceID>` key 前缀与 JSON 协议，支持两端混用互发现。
- **自动补齐默认标识**：`Register` 在 `inst.ID` / `RegisterTime` 为空时自动生成 UUID v4 与时间戳。
- **外部控制面 `OnChange`**：若外部直接修改 etcd 中的实例 key 以触发 `WithOnStatusChange` 回调，必须携带 `clientv3.WithIgnoreLease()` 保留原租约，避免剥离租约导致所有权校验失败。

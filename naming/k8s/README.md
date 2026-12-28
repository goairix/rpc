# github.com/goairix/rpc/naming/k8s

基于 Kubernetes `EndpointSlice`（`discovery.k8s.io/v1`）的 `github.com/goairix/rpc` 只读服务发现子模块。

> 在 Kubernetes 中，服务注册与生命周期由 Deployment、Service 与 ReadinessProbe 托管，本包刻意仅实现 `naming.Discovery`。对于简单场景，也可以零依赖直接使用 `client.DialAddress("dns:///svc.ns.svc.cluster.local:9000")`（Headless Service）。

## 安装

```bash
go get github.com/goairix/rpc/naming/k8s
```

## 快速开始

```go
disc, err := k8s.New(k8s.Config{
    Namespace:       "prod", // 留空自动读取 InCluster ServiceAccount namespace
    DefaultPortName: "grpc",
})
if err != nil {
    log.Fatal(err)
}
defer disc.Close()

cli, err := rpc.NewClient(
    rpc.WithInsecure(), // 生产环境请改用 rpc.WithTLS(creds)
    rpc.WithDiscovery(disc),
    rpc.WithLB(rpc.WeightedRoundRobin),
)
```

## 最小 RBAC 权限

仅需对目标 Namespace 授予 `discovery.k8s.io/endpointslices` 的 `get`、`list`、`watch` 权限。

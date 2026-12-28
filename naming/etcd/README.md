# github.com/goairix/rpc/naming/etcd

基于 etcd v3 的 `github.com/goairix/rpc` 服务注册与发现子模块。

## 安装

```bash
go get github.com/goairix/rpc/naming/etcd
```

## 快速开始

```go
backend, err := etcd.New(etcd.Config{
    Endpoints:   []string{"127.0.0.1:2379"},
    Namespace:   "myapp",
    DialTimeout: 2 * time.Second,
    LeaseTTL:    5 * time.Second,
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

- 复用单一 etcd v3 客户端，同时实现 `naming.Registrar` 与 `naming.Discovery`；
- 租约自动续期与断链重建（保持稳定实例 ID、注册时间与 key），部分失败自动撤销租约；
- 自身 key Watch 支持 compaction 线性重同步、瞬断退避恢复与控制面变更回调；
- 服务发现通过原子 `Get(R) -> Watch(R+1)` 保证无事件间隙。

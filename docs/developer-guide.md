# GoAirix RPC 开发与对接文档（v1.0 GA）

本文面向使用 `github.com/goairix/rpc` 构建微服务的业务开发者，提供从安装选型、服务端与客户端接入、多注册中心对接、服务治理、错误处理、可观测性到自定义扩展与上线排障的完整指南。

---

## 1. 模块选型与安装

核心模块零注册中心依赖；按实际基础设施按需引入对应 `naming/*` 子模块：

| 场景 | 模块路径 | 最低 Go 版本 | 安装命令 |
| :--- | :--- | :--- | :--- |
| 核心框架（必选） | `github.com/goairix/rpc` | `1.25.0` | `go get github.com/goairix/rpc@v1.0.0` |
| etcd 注册与发现 | `github.com/goairix/rpc/naming/etcd` | `1.26.0` | `go get github.com/goairix/rpc/naming/etcd@v1.0.0` |
| Consul 注册与发现 | `github.com/goairix/rpc/naming/consul` | `1.26.10` | `go get github.com/goairix/rpc/naming/consul@v1.0.0` |
| Nacos（2.x / 3.x）注册与发现 | `github.com/goairix/rpc/naming/nacos` | `1.25.0` | `go get github.com/goairix/rpc/naming/nacos@v1.0.0` |
| Kubernetes EndpointSlice 只读发现 | `github.com/goairix/rpc/naming/k8s` | `1.26.0` | `go get github.com/goairix/rpc/naming/k8s@v1.0.0` |
| `goairix/registry` 适配器 | `github.com/goairix/rpc/naming/registry` | `1.26.11` | `go get github.com/goairix/rpc/naming/registry@v1.0.0` |
| 静态列表 / K8s Headless DNS / 直连 | 内置于根模块 | `1.25.0` | 无需额外子模块 |

---

## 2. 服务端开发对接

### 2.1 标准生产服务端模板（含零停机 `Drain` + `Shutdown`）

```go
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"
	"google.golang.org/grpc/keepalive"

	"github.com/goairix/rpc"
	"github.com/goairix/rpc/limiter"
	"github.com/goairix/rpc/metrics"
	"github.com/goairix/rpc/naming"
	"github.com/goairix/rpc/naming/etcd"
	// pb "your/module/gen/user/v1"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// 1. 初始化注册中心后端（无注册中心场景如 K8s Service 可省略此步）
	backend, err := etcd.New(etcd.Config{
		Endpoints:   []string{"127.0.0.1:2379"},
		Namespace:   "myapp",
		DialTimeout: 2 * time.Second,
		LeaseTTL:    5 * time.Second,
		Logger:      logger,
	})
	if err != nil {
		panic(err)
	}
	defer backend.Close()

	// 2. 初始化实例级 OTel 指标采集器
	recorder, err := metrics.NewRecorder(otel.Meter("user-service"), "myapp")
	if err != nil {
		panic(err)
	}

	// 3. 配置方法级限流（按 gRPC FullMethod）
	methodLim := limiter.NewMethodLimiter(
		limiter.NewTokenBucketLimiter(500, 1000), // 默认限流
		map[string]limiter.RateLimiter{
			"/user.v1.UserService/CreateUser": limiter.NewTokenBucketLimiter(100, 200),
		},
	)

	// 4. 构建统一 Server
	srv, err := rpc.NewServer(
		rpc.WithAddress(":9000"),
		rpc.WithAdvertiseAddress("10.0.1.12:9000"), // 容器/NAT 环境填写对外可达地址
		rpc.WithRegistry(backend),
		rpc.WithLogger(logger),
		rpc.WithMetrics(recorder),
		rpc.WithMaxInFlight(1000),
		rpc.WithMethodLimiter(methodLim),
		rpc.WithServerLimits(4<<20, 4<<20, 256), // 4MiB 报文上限, 256 并发流
		rpc.WithServerKeepalive(
			keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true},
			keepalive.ServerParameters{MaxConnectionIdle: 5 * time.Minute, Time: 30 * time.Second, Timeout: 10 * time.Second},
		),
		rpc.WithSanitizeErrors(true),              // 生产环境开启未知错误脱敏
		rpc.WithReflection(false),                 // 生产环境关闭服务反射
		rpc.WithShutdownDrainDelay(5*time.Second), // 摘流后等待客户端同步的静默窗口
		rpc.WithOnStatusChange(func(inst naming.Instance) {
			logger.Info("external control-plane updated instance",
				slog.String("service", inst.ServiceName),
				slog.Int("weight", inst.Weight),
				slog.String("status", string(inst.Status)),
			)
		}),
	)
	if err != nil {
		panic(err)
	}

	// 5. 编译期类型安全注册业务服务（健康状态 SERVING 与注册中心发布将延迟到监听启动后）
	// err = rpc.RegisterService[pb.UserServiceServer](
	//     srv,
	//     pb.RegisterUserServiceServer,
	//     &userHandler{},
	//     rpc.WithServiceName("user.v1.UserService"),
	//     rpc.WithServiceVersion("v1.2.0"),
	//     rpc.WithServiceEnv("prod"),
	//     rpc.WithServiceWeight(100),
	//     rpc.WithServiceTags("canary"),
	//     rpc.WithServiceMetadata(map[string]string{"lane": "blue", "zone": "cn-east-1a"}),
	// )

	// 6. 可选：暴露本机 preStop 摘流端点供 K8s lifecycle.preStop 调用
	go func() {
		mux := http.NewServeMux()
		mux.HandleFunc("/prestop", func(w http.ResponseWriter, r *http.Request) {
			if err := srv.Drain(r.Context()); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		_ = http.ListenAndServe("127.0.0.1:9091", mux)
	}()

	// 7. 启动服务并监听系统信号优雅停服
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve()
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server exited unexpectedly", slog.String("error", err.Error()))
		}
	case sig := <-sigCh:
		logger.Info("received signal, shutting down", slog.String("signal", sig.String()))
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			logger.Error("graceful shutdown error", slog.String("error", err.Error()))
		}
	}
}
```

### 2.2 服务端常用 `ServerOption` 速查

| Option | 说明 |
| :--- | :--- |
| `WithAddress(addr)` | 监听地址（默认 `":0"`） |
| `WithAdvertiseAddress(addr)` | 注册中心发布地址（缺省使用监听器实际绑定地址） |
| `WithRegistry(r)` | 绑定 `naming.Registrar`；不传则运行为本地无注册服务 |
| `WithCloseRegistryOnShutdown(bool)` | `Shutdown` 时是否连同关闭 `Registrar` 自身（默认 `false`，仅注销本服务实例） |
| `WithServerTLS(creds)` | 配置服务端 TLS / mTLS（传 `nil` 返回 `ErrNilTransportCredentials`） |
| `WithServerLimits(recv, send, streams)` | 最大收/发报文体积与单连接最大并发流 |
| `WithServerKeepalive(ep, sp)` | HTTP/2 Keepalive 策略 |
| `WithMaxInFlight(n)` / `WithMethodLimiter(ml)` / `WithLimiter(l)` | 并发上限 / 方法级限流 / 全局令牌桶限流（均自动放行 Health） |
| `WithLogger(log)` / `WithMetrics(rec)` | 实例级 `*slog.Logger` 与 `*metrics.Recorder` |
| `WithSanitizeErrors(bool)` / `WithReflection(bool)` | 未知错误脱敏 / gRPC 反射开关 |
| `WithShutdownDrainDelay(d)` | 摘除完成到 `GracefulStop` 之间的传播静默窗口 |
| `WithOnStatusChange(cb)` | 注册外部控制面变更实例元数据的回调 |
| `WithGRPCOptions(opts...)` | 追加原生 `grpc.ServerOption` |

---

## 3. 客户端开发对接

### 3.1 统一 `Client` 生产配置模板

```go
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"go.opentelemetry.io/otel"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"

	"github.com/goairix/rpc"
	"github.com/goairix/rpc/breaker"
	"github.com/goairix/rpc/metrics"
	"github.com/goairix/rpc/naming"
	"github.com/goairix/rpc/retry"
)

func newRPCClient(discovery naming.Discovery) (rpc.Client, error) {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	rec, err := metrics.NewRecorder(otel.Meter("order-client"), "myapp")
	if err != nil {
		return nil, err
	}

	return rpc.NewClient(
		// 1. 传输安全（必选其一：WithTLS(creds) 或 WithInsecure()）
		rpc.WithInsecure(),

		// 2. 服务发现与实例过滤
		rpc.WithDiscovery(discovery,
			naming.WithFilter(
				naming.FilterByEnv("prod"),
				naming.FilterByTags("canary"),
			),
			naming.WithResyncInterval(30*time.Minute),
			naming.WithLogger(logger),
		),

		// 3. 负载均衡策略：rpc.WeightedRoundRobin / rpc.RoundRobin / rpc.PickFirst
		rpc.WithLB(rpc.WeightedRoundRobin),

		// 4. 按服务独立隔离熔断器
		rpc.WithDefaultBreaker(
			breaker.WithFailureThreshold(5),
			breaker.WithSuccessThreshold(2),
			breaker.WithTimeout(15*time.Second),
			breaker.WithHalfOpenRetryInterval(1*time.Second),
		),

		// 5. 带 Full-Jitter 与预算控制的重试（仅对幂等读接口建议开启，或按需在 DialOption 单服务开启）
		rpc.WithRetry(&retry.Policy{
			MaxAttempts:       3,
			InitialBackoff:    100 * time.Millisecond,
			MaxBackoff:        2 * time.Second,
			BackoffMultiplier: 2.0,
			RetryableCodes:    []codes.Code{codes.Unavailable, codes.ResourceExhausted},
			Budget:            retry.NewBudget(10*time.Second, 10, 0.2),
		}),

		// 6. 默认 Unary 超时（不影响 Stream）与 Keepalive
		rpc.WithDefaultTimeout(5*time.Second),
		rpc.WithClientKeepalive(30*time.Second, 10*time.Second, backoff.DefaultConfig),

		// 7. 实例级日志与指标
		rpc.WithClientLogger(logger),
		rpc.WithClientMetrics(rec),
	)
}
```

### 3.2 三种连接方式与单服务覆盖

```go
// 方式 1：通过服务发现连接（连接按 serviceName 自动缓存复用）
userConn, err := cli.Conn("user.v1.UserService")

// 针对写操作密集型服务覆盖单独策略（将 MaxAttempts 设为 1 禁用重试、调整超时）
payConn, err := cli.Conn("pay.v1.PayService",
	rpc.WithDialRetry(&retry.Policy{MaxAttempts: 1}),
	rpc.WithDialTimeout(10*time.Second),
	rpc.WithDialLB(rpc.RoundRobin),
)

// 方式 2：Kubernetes Headless Service 零注册中心 DNS 发现
k8sConn, err := cli.DialAddress("dns:///user-svc.prod.svc.cluster.local:9000")

// 方式 3：固定地址直连（自动补全 passthrough:///）
directConn, err := cli.DialAddress("127.0.0.1:9000")

// 动态淘汰连接（下次 Conn/DialAddress 自动重建）
_ = cli.Remove("user.v1.UserService")

// 进程退出时释放全部连接
defer cli.Close()
```

### 3.3 开启 TLS / mTLS

```go
// 服务端 TLS
serverCreds, err := credentials.NewServerTLSFromFile("server.crt", "server.key")
srv, err := rpc.NewServer(rpc.WithServerTLS(serverCreds), ...)

// 客户端 TLS
clientCreds, err := credentials.NewClientTLSFromFile("ca.crt", "rpc.example.com")
cli, err := rpc.NewClient(rpc.WithTLS(clientCreds), ...)
```

---

## 4. 六种后端对接配置指南

### 4.1 etcd（`naming/etcd`）

```go
import "github.com/goairix/rpc/naming/etcd"

backend, err := etcd.New(etcd.Config{
	Endpoints:   []string{"10.0.0.1:2379", "10.0.0.2:2379"},
	Namespace:   "myapp",
	DialTimeout: 2 * time.Second,
	LeaseTTL:    5 * time.Second,
	Username:    "rpc-user",
	Password:    "secret",
	TLS:         tlsCfg,
	Logger:      logger,
})
defer backend.Close()
// 同时传给 rpc.WithRegistry(backend) 和 rpc.WithDiscovery(backend)
```

### 4.2 Consul（`naming/consul`）

```go
import "github.com/goairix/rpc/naming/consul"

backend, err := consul.New(consul.Config{
	Address:                 "127.0.0.1:8500",
	Token:                   os.Getenv("CONSUL_HTTP_TOKEN"),
	Datacenter:              "dc1",
	TTL:                     10 * time.Second,
	DeregisterCriticalAfter: 30 * time.Second,
	WaitTime:                30 * time.Second,
	DialTimeout:             3 * time.Second,
	Logger:                  logger,
})
defer backend.Close()
```

### 4.3 Nacos 2.x / 3.x（`naming/nacos`）

```go
import "github.com/goairix/rpc/naming/nacos"

backend, err := nacos.New(nacos.Config{
	Servers:     []nacos.ServerAddr{{Host: "127.0.0.1", Port: 8848}},
	NamespaceID: "public",
	GroupName:   "DEFAULT_GROUP",
	ClusterName: "DEFAULT",
	Username:    os.Getenv("NACOS_USERNAME"),
	Password:    os.Getenv("NACOS_PASSWORD"),
	Timeout:     5 * time.Second,
	Logger:      logger,
})
defer backend.Close()
```

> **对接 Nacos 3.x 注意事项**：
> 1. 需同时放通服务端 HTTP/OpenAPI 端口（默认 `8848`）与 gRPC 端口（`Port + 1000`，默认 `9848`）；
> 2. Nacos 3.x 移除了默认 `nacos/nacos` 弱口令，开启鉴权时需提前初始化账号并传入 `Username`/`Password`；
> 3. 本子模块已内置 `UpdateCacheWhenEmpty: true`，服务最后一个实例注销时客户端可实时清空缓存。

### 4.4 Kubernetes EndpointSlice 只读发现（`naming/k8s`）

```go
import "github.com/goairix/rpc/naming/k8s"

disc, err := k8s.New(k8s.Config{
	// InCluster 运行时 Client 与 RestConfig 均可留空，自动加载 ServiceAccount 配置与 Namespace
	Namespace:       "prod",
	DefaultPortName: "grpc", // 优先匹配名称为 grpc 的 TCP 端口
	WeightAnnotation: "rpc.goairix.io/weight",
	Logger:          logger,
})
defer disc.Close()

cli, err := rpc.NewClient(
	rpc.WithTLS(clientCreds),
	rpc.WithDiscovery(disc),
	rpc.WithLB(rpc.WeightedRoundRobin),
)
// serviceName 即为目标 Kubernetes Service 名称
conn, err := cli.Conn("user-service")
```

最小 RBAC 清单：

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: rpc-endpointslice-reader
  namespace: prod
rules:
  - apiGroups: ["discovery.k8s.io"]
    resources: ["endpointslices"]
    verbs: ["get", "list", "watch"]
```

> 若无需权重注解与自定义过滤，也可零依赖直接使用 `cli.DialAddress("dns:///user-service.prod.svc.cluster.local:9000")`（配合 `clusterIP: None` Headless Service）。

### 4.5 `goairix/registry` 适配器（`naming/registry`）

`naming/registry` 本身不包含 etcd / Consul / Nacos 驱动，是一个将 [`github.com/goairix/registry`](https://github.com/goairix/registry) 桥接为 `rpc/naming` 接口的薄适配器子模块。

- **适用场景**：同一进程内同时存在 HTTP 与 gRPC 服务，或整个 GoAirix 生态（网关、`goairix/cli`、HTTP、RPC）已统一采用 `github.com/goairix/registry` 作为注册发现底座，希望**复用同一条注册中心连接池**时使用。
- **无需使用的场景**：若服务直接选用 `naming/etcd`、`naming/consul`、`naming/nacos`、`naming/k8s` 或 `dns:///`，无需引入本模块。

```go
import (
	regEtcd "github.com/goairix/registry/backend/etcd"
	"github.com/goairix/rpc"
	"github.com/goairix/rpc/naming/registry"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// 1. 进程内复用同一个 goairix/registry 底座（可同时服务 HTTP 与 gRPC）
baseBackend, err := regEtcd.New(clientv3.Config{
	Endpoints:   []string{"127.0.0.1:2379"},
	DialTimeout: 3 * time.Second,
}, 5*time.Second)
if err != nil {
	panic(err)
}
defer baseBackend.Close()

// 2. 通过薄适配器桥接给 rpc.Server / rpc.Client（协议固定映射为 registry.GRPC）
registrar := registry.NewRegistrar(baseBackend, "prod")
discovery := registry.NewDiscovery(baseBackend, "prod")

srv, err := rpc.NewServer(
	rpc.WithAddress(":9000"),
	rpc.WithRegistry(registrar),
)
cli, err := rpc.NewClient(
	rpc.WithTLS(clientCreds),
	rpc.WithDiscovery(discovery),
)
```

> **互通与运维注意事项**：
> 1. **与 `naming/etcd` 双向互通**：在相同 `namespace` 与同一套 etcd 集群下，`naming/registry`（`goairix/registry/backend/etcd`）与 `rpc/naming/etcd` 使用完全一致的 key 前缀（`/<namespace>/<serviceName>/<instanceID>`）与 JSON 字段，支持两端混用（一端用 `naming/registry` 注册、另一端用 `naming/etcd` 发现，反之亦然），且可在同一进程内共存；
> 2. **自动身份补齐与热更新**：未传入 `inst.ID` / `RegisterTime` 时适配器自动生成 UUID v4 与时间戳；运行期支持 `reg.Update()` 动态调整权重与元数据；
> 3. **外部控制面修改 key 须保留 Lease**：通过运维脚本或控制面直接修改 etcd 中实例 key 以触发 `rpc.WithOnStatusChange` 回调时，**必须附带 `clientv3.WithIgnoreLease()`（或原 `WithLease`）**；直接裸 `Put` 会剥离租约并被 `goairix/registry/backend/etcd` 判定为所有权丢失（防止产生永不过期的僵尸 key）。

### 4.6 静态发现（`naming/static`）

```go
import (
	"github.com/goairix/rpc/naming"
	"github.com/goairix/rpc/naming/static"
)

disc := static.New(map[string][]naming.Instance{
	"user.v1.UserService": {
		{ID: "u1", ServiceName: "user.v1.UserService", Address: "10.0.0.1:9000", Weight: 80, Status: naming.StatusUp},
		{ID: "u2", ServiceName: "user.v1.UserService", Address: "10.0.0.2:9000", Weight: 20, Status: naming.StatusUp},
	},
})
defer disc.Close()

// 运行期支持动态热更新实例列表
disc.Update("user.v1.UserService", newInstances)
```

---

## 5. 标准错误处理与透传

### 5.1 服务端抛出结构化错误

```go
import (
	rpcErrors "github.com/goairix/rpc/errors"
	"google.golang.org/grpc/codes"
)

// 业务错误：不触发熔断器，服务端日志按 Info 级别记录
func (h *orderHandler) CreateOrder(ctx context.Context, req *pb.CreateOrderReq) (*pb.CreateOrderResp, error) {
	if balance < req.Amount {
		return nil, rpcErrors.NewBusiness(codes.FailedPrecondition, "INSUFFICIENT_BALANCE", "账户余额不足").
			WithDomain("order.service").
			WithMetadata(map[string]string{
				"account_id": req.AccountId,
				"required":   strconv.FormatInt(req.Amount, 10),
			})
	}
	// 系统错误：触发熔断器计数，服务端日志按 Error 级别记录
	if err := h.db.Insert(ctx, req); err != nil {
		return nil, rpcErrors.New(codes.Internal, "DB_WRITE_FAILED", "订单写入失败")
	}
	return &pb.CreateOrderResp{}, nil
}
```

### 5.2 客户端解析结构化错误

```go
resp, err := orderClient.CreateOrder(ctx, req)
if err != nil {
	if rpcErrors.IsBusinessError(err) {
		if e, ok := rpcErrors.ToError(err); ok {
			// e.Code == codes.FailedPrecondition
			// e.Reason == "INSUFFICIENT_BALANCE"
			// e.Domain == "order.service"
			// e.Metadata["account_id"]
			return handleBusinessError(e)
		}
	}
	return err
}
```

---

## 6. 自定义路由与扩展

### 6.1 在自定义 Balancer / Picker 中读取端点元数据（泳道/灰度路由）

通用 `naming` Resolver 已将完整实例元数据写入每个 `grpcResolver.Endpoint`，自定义 Balancer/Picker 可直接安全读取：

```go
import "github.com/goairix/rpc/endpoint"

meta, ok := endpoint.GetMetadataFromEndpoint(ep)
if ok {
	lane := meta.Properties["lane"] // e.g. "blue"
	zone := meta.Properties["zone"] // e.g. "cn-east-1a"
	// meta.Version / meta.Env / meta.Tags / meta.Weight / meta.ID
}
```

### 6.2 实现自定义服务发现/注册后端

只需实现 `github.com/goairix/rpc/naming` 中的最小接口：

- `naming.Registrar`：`Register(ctx, inst, opts...) (Registration, error)`、`Close() error`
- `naming.Discovery`：`GetInstances(ctx, serviceName) ([]Instance, error)`、`Watch(ctx, serviceName) (Watcher, error)`、`Close() error`

实现 `Watch` 时务必遵循 **Watcher 原子初始快照契约**：首次 `Next(ctx)` 立即返回当前全量实例快照，后续 `Next(ctx)` 在变更发生时返回全量快照；全下线时返回空切片 `[]naming.Instance{}`。

---

## 7. 生产上线 Checklist 与常见排查

### 上线前检查清单

- [ ] 客户端使用 `rpc.WithTLS(creds)`（内网零信任外严禁明文 `WithInsecure()`）
- [ ] 服务端开启 `rpc.WithSanitizeErrors(true)`、关闭 `rpc.WithReflection(false)`
- [ ] 服务端配置 `WithServerLimits`、`WithMaxInFlight` 与 `WithShutdownDrainDelay`
- [ ] 容器/NAT 环境已配置 `WithAdvertiseAddress` 为其他节点可达 IP:Port
- [ ] K8s Deployment 配置了 `preStop` 调用 `srv.Drain(ctx)` 或足够长的 `terminationGracePeriodSeconds`（大于 `shutdownDrainDelay` + 最大 RPC 耗时）
- [ ] 非幂等写接口禁止配置全局自动重试（使用 `rpc.WithDialRetry(&retry.Policy{MaxAttempts: 1})` 显式关闭，或仅在幂等读服务上按需开启 `WithDialRetry`）
- [ ] 重试策略已配置 `retry.Budget`，防止下游抖动引发重试风暴

### 常见问题排查（FAQ）

1. **`NewClient` 返回 `rpc: transport security not set (use WithTLS or WithInsecure)`**
   - v1.0 禁止默认明文连接，请显式传入 `rpc.WithTLS(creds)` 或（仅开发/受控内网）`rpc.WithInsecure()`。
2. **客户端报错 `no children to pick from`**
   - 检查服务端是否已调用 `Serve()` / `ServeListener()`（v1.0 采用监听后延迟发布）；
   - 检查 `WithFilter`（`Env`/`Version`/`Tags`）是否过滤掉了所有实例；
   - K8s 场景检查 Pod `ReadinessProbe` 是否就绪、RBAC 是否拥有 `discovery.k8s.io/endpointslices` 权限。
3. **业务错误是否会触发熔断或重试？**
   - `breaker.DefaultIsFailure` 默认忽略 `rpcErrors.IsBusinessError(err)` 与 `context.Canceled`；
   - `retry.DefaultRetryPolicy` 仅对 `codes.Unavailable` / `codes.ResourceExhausted` 重试，业务错误建议选用 `InvalidArgument`/`FailedPrecondition`/`NotFound`/`AlreadyExists`/`PermissionDenied` 等非重试码。
4. **从 `v0.3.x` 升级**
   - 请直接查阅 [MIGRATION.md](../MIGRATION.md) 的逐项 API 对照表。

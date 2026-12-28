# GoAirix RPC v1.0 (GA) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Evolve `github.com/goairix/rpc` into a production-ready GA (`v1.0.0`) multi-module gRPC framework with zero registry dependencies in the root module, unified `Server`/`Client` APIs, standard `ErrorInfo` errors, instance-scoped observability, and pluggable `etcd`, `consul`, `nacos`, `k8s`, and `registry` submodules.

**Architecture:** Extract a zero-dependency `naming` core (`Registrar`, `Discovery`, `Watcher`, `InstanceFilter`, and a single connection-local `NewResolverBuilder`) so every backend lives in its own Go submodule (`naming/<backend>/go.mod`). Unify `Server` (with generic `RegisterService[T]`) and `Client` (with built-in pooling, DNS/direct dialing, and per-service breaker isolation), migrate errors to standard gRPC `codes.Code` + `errdetails.ErrorInfo`, and replace global `zap`/`metrics` singletons with `*slog.Logger` and `*metrics.Recorder` injection.

**Tech Stack:** Go 1.25+, `google.golang.org/grpc`, `google.golang.org/protobuf`, `google.golang.org/genproto/googleapis/rpc/errdetails`, `go.opentelemetry.io/otel/metric`, `golang.org/x/time`, stdlib `log/slog`, and backend SDKs isolated in submodules (`go.etcd.io/etcd/client/v3`, `github.com/hashicorp/consul/api`, `github.com/nacos-group/nacos-sdk-go/v2`, `k8s.io/client-go`, `github.com/goairix/registry`).

**Spec:** `docs/superpowers/specs/2026-12-28-rpc-v1-ga-architecture-design.md`

## Global Constraints

- Go version floor: `go 1.25.0` across root module and every `naming/*` submodule.
- Root module `github.com/goairix/rpc` MUST have zero direct or indirect dependencies on `etcd`, `consul`, `nacos`, `k8s.io/client-go`, `go.uber.org/zap`, `github.com/pkg/errors`, or `github.com/goairix/registry`.
- NEVER commit relative `replace github.com/goairix/rpc => ../..` directives into `naming/*/go.mod`; resolve local modules via `go.work` during development and CI, and publish root `v1.0.0` before `naming/*/v1.0.0`.
- `Discovery.Watch(ctx, serviceName)` MUST atomically capture its initial snapshot and yield it as the first `Watcher.Next(ctx)` value (eliminating Get-then-Watch revision gaps).
- `Server` defers `Registrar.Register` until `ServeListener(lis)` binds the real listener address (eliminating startup `ConnectionRefused` races and supporting `:0` ports).
- `NewClient` MUST require explicit `WithTLS(creds)` or `WithInsecure()` (returning `ErrNoTransportSecurity` if neither is provided); `ClientTimeout` applies ONLY to Unary RPCs.
- `breaker.DefaultIsFailure` excludes both business errors (`errors.IsBusinessError`) and caller-initiated cancellations (`context.Canceled` / `codes.Canceled`).
- `errors.IsBusinessError` inspects `st.Proto().GetDetails()` `TypeUrl` before unmarshaling so non-`ErrorInfo` errors incur 0 unmarshaling and 0 allocs.
- Never call process-global `google.golang.org/grpc/resolver.Register`; bind resolvers per-connection via `grpc.WithResolvers`.
- Keep `naming/etcd` key format `/<namespace>/<serviceName>/<instanceID>` and `ServiceMetadata` JSON fields compatible with existing control planes.
- Keep balancer names `pick_first`, `round_robin`, `weighted_round_robin` unchanged.
- All public constructors return `(T, error)` and fail fast on invalid config instead of deferring `initErr`.
- Hot paths (`weightedPicker.Pick`, `breaker.Execute`, `middleware.Chain`, `middleware.StreamChain`, `metrics.Recorder.Record`) MUST remain `0 allocs/op`.
- Every module must pass `GOWORK=off go vet ./...`, `GOWORK=off go build ./...`, and `GOWORK=off go test -race ./... -count=1`.
- Never create or use Git worktrees; never modify historical docs under `docs/superpowers/` prior to 2026-12-28.

## Review Focus

- **Per-service circuit breaker isolation (Task 5):** Failing calls to `service-a` via `Client` configured with `WithDefaultBreaker` must NOT trip or block calls to `service-b`.
- **Standard gRPC wire code + `ErrorInfo` round-trip (Task 1):** Business errors serialized via `FromErrorSanitized` must keep a standard gRPC code (`0..16`), preserve `Reason`/`Domain`/`Metadata` through `ToError`, and return `IsBusinessError == true`.
- **Retry budget exhaustion under sustained outage (Task 2):** Sustained `Unavailable` failures must stop retrying once `retry.Budget` is depleted without blocking or leaking timers.
- **K8s `EndpointSlice` unready/terminating filtering & named port matching (Task 8):** Endpoints with `Ready=false` or `Terminating=true` are excluded; slices with multiple ports select `DefaultPortName`.
- **Backend watcher cancellation and concurrent idempotent `Close()` (Tasks 4, 6, 7):** Canceling a watch context or calling `Close()` concurrently/twice must exit all goroutines cleanly under `-race`.

---

### Task 1: Standardize `errors`, Clean `endpoint`, and Make `metrics` Instance-Scoped

**Files:**
- Modify: `errors/errors.go`, `errors/errors_test.go`
- Modify: `endpoint/weight.go`, `endpoint/weight_test.go`
- Modify: `metrics/metrics.go`, `metrics/metrics_test.go`
- Modify: `breaker/breaker.go`, `breaker/breaker_test.go` (update `DefaultIsFailure` test to use `errors.NewBusiness`)

**Interfaces:**
- Produces:
  - `errors`: `type Error struct { Code codes.Code; Reason, Domain, Message string; Metadata map[string]string; Business bool; Details []proto.Message }`, `New(code codes.Code, reason, message string) *Error`, `NewBusiness(code codes.Code, reason, message string) *Error`, `(*Error).WithDomain`, `(*Error).WithMetadata`, `(*Error).WithDetails`, `FromError(error) error`, `FromErrorSanitized(error) error`, `ToError(error) (*Error, bool)`, `IsBusinessError(error) bool`, `ErrorHandlingInterceptor(sanitize bool)`, `StreamErrorHandlingInterceptor(sanitize bool)`.
  - `endpoint`: `WithEndpointWeight(grpcResolver.Endpoint, int) grpcResolver.Endpoint`, `GetWeightFromEndpoint(grpcResolver.Endpoint) int` (legacy `WithWeight`/`GetWeightFromAddr` removed).
  - `metrics`: `type Recorder struct`, `NewRecorder(m metric.Meter, namespace string) (*Recorder, error)`, `(*Recorder).RecordServerRequest(ctx, method, status string, duration float64)`, `(*Recorder).RecordClientRequest(ctx, method, status string, duration float64)` (with bounded cache & `_other` overflow).

- [ ] **Step 1: Write failing tests for `errors` (`ErrorInfo` wire round-trip, `FromErrorSanitized`, `IsBusinessError`), `endpoint` (endpoint-only weight API), and `metrics.Recorder` (independent instances + server/client recording + bounded overflow)**

Pin Review Focus item #2 in `errors/errors_test.go`:
```go
func TestErrorInfoWireRoundTripAndSanitize(t *testing.T) {
	biz := NewBusiness(codes.FailedPrecondition, "INSUFFICIENT_BALANCE", "balance too low").
		WithDomain("order.service").
		WithMetadata(map[string]string{"account": "a1"})
	wireErr := FromErrorSanitized(biz)
	if status.Code(wireErr) != codes.FailedPrecondition {
		t.Fatalf("wire code = %v, want FailedPrecondition", status.Code(wireErr))
	}
	if !IsBusinessError(wireErr) {
		t.Fatal("wire business error not detected by IsBusinessError")
	}
	parsed, ok := ToError(wireErr)
	if !ok || !parsed.Business || parsed.Reason != "INSUFFICIENT_BALANCE" || parsed.Domain != "order.service" || parsed.Metadata["account"] != "a1" {
		t.Fatalf("parsed = %+v, ok=%v", parsed, ok)
	}
	plainWire := FromErrorSanitized(stderrors.New("pg: auth failed"))
	if status.Code(plainWire) != codes.Unknown || status.Convert(plainWire).Message() != "internal server error" {
		t.Fatalf("sanitized plain error = %v", plainWire)
	}
}
```
Add `TestRecorderSupportsMultipleIndependentInstances` and `BenchmarkRecorderRecordServerRequest` in `metrics/metrics_test.go`.

- [ ] **Step 2: Run tests to verify failure**

Run: `cd rpc && GOWORK=off go test ./errors ./endpoint ./metrics ./breaker -count=1`
Expected: FAIL (missing `NewBusiness`, `NewRecorder`, etc.).

- [ ] **Step 3: Implement `errors/errors.go`, `endpoint/weight.go`, `metrics/metrics.go`, and update `breaker/breaker_test.go`**

In `errors/errors.go`: serialize `*Error` using `status.New(e.Code, e.Message)` with `&errdetails.ErrorInfo{Reason, Domain, Metadata}` (marking `rpc.error_class=business` when `e.Business` is true); in `IsBusinessError(err)`, fast-check `*Error.Business` first, then inspect `st.Proto().GetDetails()` for `TypeUrl == "type.googleapis.com/google.rpc.ErrorInfo"` before unmarshaling so non-`ErrorInfo` errors incur 0 unmarshaling/allocs. In `breaker/breaker.go`: update `DefaultIsFailure` to also treat `context.Canceled` / `codes.Canceled` as non-failure.
In `endpoint/weight.go`: remove deprecated `WithWeight` and `GetWeightFromAddr`, keeping `WithEndpointWeight` and `GetWeightFromEndpoint` (with legacy `Addresses[0].Attributes` fallback inside `GetWeightFromEndpoint` removed or kept clean for `Endpoint.Attributes` only).
In `metrics/metrics.go`: refactor global `currentMetrics` into instance-owned `*Recorder` with separate server/client counters & histograms and shared bounded `sync.Map` attribute option cache (`maxRequestMetricOptions = 1024`, overflow label `_other`).

- [ ] **Step 4: Run tests and benchmarks to verify pass and 0 allocs/op**

Run: `cd rpc && GOWORK=off go test -race ./errors ./endpoint ./metrics ./breaker -count=1 && GOWORK=off go test ./metrics ./breaker -run '^$' -bench . -benchmem -count=1`
Expected: PASS, `0 B/op`, `0 allocs/op`.

- [ ] **Step 5: Commit**

```bash
git add errors/ endpoint/ metrics/ breaker/
git commit -m "feat!(core): standardize ErrorInfo errors, instance-scoped metrics, and clean endpoint weights"
```

---

### Task 2: Upgrade `limiter`, `retry` (Budget & Predicate), and `middleware` (`*slog.Logger`, Client Interceptors, `ClientTimeout`)

**Files:**
- Modify: `limiter/limiter.go`, `limiter/limiter_test.go`
- Modify: `retry/retry.go`, `retry/retry_test.go`
- Modify: `middleware/logging.go`, `middleware/logging_test.go`
- Modify: `middleware/metrics.go`, `middleware/middleware.go`, `middleware/middleware_test.go`, `middleware/recovery.go`
- Create: `middleware/client.go`, `middleware/client_test.go`

**Interfaces:**
- Consumes: `errors.IsBusinessError`, `metrics.Recorder`, `breaker.IsCircuitOpen`
- Produces:
  - `limiter`: `NewMethodLimiter(defaultLimiter RateLimiter, perMethod map[string]RateLimiter) *MethodLimiter`, `MethodRateLimitInterceptor(*MethodLimiter)`, `StreamMethodRateLimitInterceptor(*MethodLimiter)`, `NewConcurrencyLimiter(maxInFlight int) *ConcurrencyLimiter`, `ConcurrencyLimitInterceptor(*ConcurrencyLimiter)`, `StreamConcurrencyLimitInterceptor(*ConcurrencyLimiter)` (all bypassing `/grpc.health.v1.Health/`).
  - `retry`: `type Budget struct`, `NewBudget(ttl time.Duration, minRetriesPerSec float64, retryRatio float64) *Budget`, `Policy.Budget *Budget`, `Policy.ShouldRetry func(method string, err error) bool`.
  - `middleware`: `Recovery(log *slog.Logger)`, `StreamRecovery(log *slog.Logger)`, `Logging(log *slog.Logger)`, `StreamLogging(log *slog.Logger)`, `Metrics(rec *metrics.Recorder)`, `StreamMetrics(rec *metrics.Recorder)`, `ClientLogging(log *slog.Logger)`, `StreamClientLogging(log *slog.Logger)`, `ClientMetrics(rec *metrics.Recorder)`, `StreamClientMetrics(rec *metrics.Recorder)`, `ClientTimeout(defaultTimeout time.Duration)`.

- [ ] **Step 1: Write failing tests**

Pin Review Focus item #3 in `retry/retry_test.go`:
```go
func TestRetryBudgetStopsStormOnSustainedFailures(t *testing.T) {
	budget := NewBudget(time.Second, 2, 0.1) // 最多 2 次/秒保底重试
	policy := &Policy{
		MaxAttempts:     5,
		InitialBackoff:  time.Millisecond,
		DisableJitter:   true,
		RetryableErrors: []codes.Code{codes.Unavailable},
		Budget:          budget,
	}
	invocations := 0
	for range 5 {
		_ = Interceptor(policy)(context.Background(), "/svc/Op", nil, nil, nil,
			func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				invocations++
				return status.Error(codes.Unavailable, "down")
			})
	}
	// 5 次原始请求 + 最多 2 次预算内重试，远小于无预算时的 25 次
	if invocations > 8 {
		t.Fatalf("invocations = %d, expected retry budget to cap retries <= 8", invocations)
	}
}
```
Add tests for `MethodLimiter`, `ConcurrencyLimiter` (rejecting at `maxInFlight+1`, releasing on return, bypassing health), `ShouldRetry`, `*slog.Logger` `Recovery`/`Logging` with `nil` logger, `ClientLogging`, `ClientMetrics`, and `ClientTimeout` (injecting deadline only when caller context has none).

- [ ] **Step 2: Run tests to verify failure**

Run: `cd rpc && GOWORK=off go test ./limiter ./retry ./middleware -count=1`
Expected: FAIL.

- [ ] **Step 3: Implement `limiter`, `retry`, and `middleware` upgrades**

In `limiter/limiter.go`: implement `MethodLimiter` (immutable read-only map lookup per `FullMethod`) and `ConcurrencyLimiter` (non-blocking channel semaphore or atomic CAS counter).
In `retry/retry.go`: implement sliding/token-bucket `Budget` (`RecordRequest()` adds `retryRatio` tokens + `minRetriesPerSec` refill; `AllowRetry()` consumes 1 token atomically) and wire `ShouldRetry` + `Budget` into `Interceptor`.
In `middleware/`: replace `go.uber.org/zap` and global `logger.Logger()` with injected `*slog.Logger` (`nil`-safe passthrough, automatically attaching `trace_id`/`span_id` when `trace.SpanContextFromContext(ctx).IsValid()`); replace global `metrics.RecordRequest` with `*metrics.Recorder` (`nil`-safe passthrough); add `middleware/client.go` with `ClientLogging`, `StreamClientLogging`, `ClientMetrics`, `StreamClientMetrics`, and Unary-only `ClientTimeout`.

- [ ] **Step 4: Run tests and benchmarks to verify pass and 0 allocs/op**

Run: `cd rpc && GOWORK=off go test -race ./limiter ./retry ./middleware -count=1 && GOWORK=off go test ./middleware -run '^$' -bench . -benchmem -count=1`
Expected: PASS, `BenchmarkUnaryChain` and `BenchmarkStreamChain` remain `0 allocs/op`.

- [ ] **Step 5: Commit**

```bash
git add limiter/ retry/ middleware/
git commit -m "feat!(governance): add method/concurrency limiters, retry budget, and slog/client middleware"
```

---

### Task 3: Core `naming` Abstractions, Generic gRPC `ResolverBuilder`, and `naming/static`

**Files:**
- Create: `naming/naming.go`, `naming/resolver.go`, `naming/resolver_test.go`
- Create: `naming/static/static.go`, `naming/static/static_test.go`
- Delete: `naming/registry.go` (replaced by `naming/naming.go`)
- Delete: `metadata/` (replaced by `naming.Instance`; `naming/etcd` will keep its own JSON wire compat struct internally in Task 5)

**Interfaces:**
- Consumes: `endpoint.WithEndpointWeight`
- Produces:
  - `naming`: `Status` (`StatusUp`, `StatusDown`, `StatusStarting`, `StatusStopping`), `Instance` + `Clone()`, `InstanceFilter`, `RegisterOptions`/`RegisterOption` (`WithOnChange`), `Registration`, `Registrar`, `Watcher`, `Discovery`, `ValidateServiceName(string) error`, `FilterByEnv(env string) InstanceFilter`, `FilterByVersion(version string) InstanceFilter`, `FilterByTags(tags ...string) InstanceFilter`, `NewResolverBuilder(d Discovery, opts ...ResolverOption) (grpcResolver.Builder, error)` (`WithScheme`, `WithFilter`, `WithResyncInterval`, `WithLogger`).
  - `naming/static`: `New(instances map[string][]naming.Instance) *Discovery` with live `Set(serviceName string, instances []naming.Instance)` pushing snapshots to active watchers.

- [ ] **Step 1: Write failing tests in `naming/resolver_test.go` and `naming/static/static_test.go`**

Cover:
1. Initial `GetInstances` + `Watch` snapshot updates -> publishes only `StatusUp` instances with weights via `endpoint.WithEndpointWeight`.
2. Rolling restart on identical `Address` with two distinct `ID`s -> prefers higher `RegisterTime`, removing old `ID` keeps new `ID` active.
3. Deterministic sorted endpoint order and explicit non-nil empty `[]grpcResolver.Endpoint{}` when zero instances remain.
4. `InstanceFilter` (`FilterByEnv`, `FilterByVersion`, `FilterByTags`) filtering out non-matching instances.
5. Watch stream error / channel close -> exponential backoff reconnect + resync without goroutine leak on `Close()`.
6. `NewResolverBuilder(nil)` fails fast with error; `naming/resolver.go` never calls global `grpcResolver.Register`.

- [ ] **Step 2: Run tests to verify failure**

Run: `cd rpc && GOWORK=off go test ./naming ./naming/static -count=1`
Expected: FAIL.

- [ ] **Step 3: Implement `naming/naming.go`, `naming/resolver.go`, and `naming/static/static.go`**

Implement `NewResolverBuilder` returning a connection-local `grpcResolver.Builder` (default scheme `"goairix"`). Call `d.Watch(ctx, serviceName)` directly so the first `Next(ctx)` atomically delivers the backend's initial snapshot without a Get-then-Watch revision gap. Keep snapshot publication coalesced, deduplicated by `Address` (preferring latest `RegisterTime`, tie-break by `ID`), sorted by `Address`, and strictly lifecycle-bound to `r.Close()`.

- [ ] **Step 4: Run tests to verify pass**

Run: `cd rpc && GOWORK=off go test -race ./naming ./naming/static -count=1`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add naming/naming.go naming/resolver.go naming/resolver_test.go naming/static/
git rm -f naming/registry.go metadata/register.go metadata/service.go
git commit -m "feat!(naming): introduce Registrar/Discovery abstractions, generic resolver, and static backend"
```

---

### Task 4: Independent Submodule `naming/etcd` (`github.com/goairix/rpc/naming/etcd`)

**Files:**
- Create: `naming/etcd/go.mod` (`module github.com/goairix/rpc/naming/etcd`)
- Create/Refactor: `naming/etcd/backend.go`, `naming/etcd/registration.go`, `naming/etcd/discovery.go`
- Delete: old `naming/etcd/builder.go`, `naming/etcd/registry.go`, `naming/etcd/resolver.go`
- Refactor Tests: `naming/etcd/registration_test.go`, `naming/etcd/discovery_test.go`, `naming/etcd/integration_test.go`

**Interfaces:**
- Consumes: `github.com/goairix/rpc/naming`
- Produces:
  - `type Config struct { Endpoints []string; Namespace string; DialTimeout time.Duration; LeaseTTL time.Duration; Username, Password string; TLS *tls.Config; Logger *slog.Logger }`
  - `New(cfg Config) (*Backend, error)` implementing `naming.Registrar` and `naming.Discovery`.

- [ ] **Step 1: Create `naming/etcd/go.mod` and write failing unit tests (`registration_test.go`, `discovery_test.go`)**

Pin Review Focus item #5 (`TestEtcdWatcherCancelAndConcurrentCloseNoLeak`) plus:
- Key format `/<namespace>/<serviceName>/<instanceID>` & `ServiceMetadata` JSON compatibility.
- Idempotent registration, stable `InstanceID`/`RegisterTime` across lease loss recovery, self-key watch with compaction resync, reentrant `Deregister` from `OnChange` callback.
- `Discovery.GetInstances` + `Discovery.Watch` snapshot delivery, compaction recovery, stale revision filtering, multi-endpoint probe, empty endpoints error.

- [ ] **Step 2: Run tests to verify failure**

Run: `cd rpc/naming/etcd && GOWORK=off go test ./... -count=1`
Expected: FAIL.

- [ ] **Step 3: Implement `naming/etcd/backend.go`, `registration.go`, `discovery.go`**

Preserve all etcd lifecycle invariants from `AGENTS.md` (single `clientv3.Client`, lease revoke on partial failure, compaction linear Get + `rev+1` watch resume, immutable fields preserved on external watch updates, deep-cloned callback payloads, `*slog.Logger` instead of `log.Printf`).

- [ ] **Step 4: Run unit, race, and real etcd integration tests**

Run: `cd rpc/naming/etcd && GOWORK=off go mod tidy && GOWORK=off go vet ./... && GOWORK=off go test -race ./... -count=1`
And with local/Docker etcd: `ETCD_INTEGRATION_ENDPOINT=127.0.0.1:23791 go test -race -run '^TestEtcd.*Integration$' -count=1 -v ./...`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add naming/etcd/
git commit -m "feat!(naming/etcd): extract etcd backend into independent Go submodule"
```

---

### Task 5: Unified `Server` (Generic `RegisterService[T]`), Unified `Client` (Per-Service Breaker + DNS/Direct), and Clean Root `go.mod`

**Files:**
- Modify: `server.go`, `server_shutdown_test.go`
- Create: `client.go`, `client_test.go`, `options.go`
- Delete: `discovery.go`, `discovery_test.go`, `client_pool.go`, `client_pool_test.go`, `config/config.go`, `logger/logger.go`
- Modify: `balancer/balancer.go`, `balancer/balancer_test.go` (remove `naming/etcd` import from `balancer_test.go` so root module has zero dependency on `naming/etcd`)

**Interfaces:**
- Consumes: `naming`, `endpoint`, `balancer`, `breaker`, `retry`, `limiter`, `middleware`, `metrics`, `errors`, `health`
- Produces:
  - `Server` interface (`Serve() error`, `ServeListener(net.Listener) error`, `Shutdown(context.Context) error`, `GRPCServer() *grpc.Server`), `NewServer(opts ...ServerOption) (Server, error)`, `RegisterService[T any](s Server, registerFn func(grpc.ServiceRegistrar, T), impl T, opts ...ServiceOption) error`, `ServerOption`s (`WithAddress`, `WithAdvertiseAddress`, `WithRegistry`, `WithLogger`, `WithMetrics`, `WithLimiter`, `WithMethodLimiter`, `WithMaxInFlight`, `WithTLS`, `WithLimits`, `WithKeepalive`, `WithReflection`, `WithSanitizeErrors`, `WithShutdownDrainDelay`, `WithOnStatusChange`, `WithGRPCOptions`), `ServiceOption`s (`WithServiceName`, `WithServiceVersion`, `WithServiceEnv`, `WithServiceWeight`, `WithServiceTags`, `WithServiceMetadata`).
  - `Client` interface (`Conn(serviceName string, opts ...DialOption) (*grpc.ClientConn, error)`, `DialAddress(target string, opts ...DialOption) (*grpc.ClientConn, error)`, `Remove(serviceName string) error`, `Close() error`), `NewClient(opts ...ClientOption) (Client, error)`, `LoadBalancer` (`PickFirst`, `RoundRobin`, `WeightedRoundRobin`), `ClientOption`s (`WithDiscovery`, `WithResolverBuilder`, `WithLB`, `WithTLS`, `WithInsecure`, `WithBreakerFactory`, `WithDefaultBreaker`, `WithRetry`, `WithDefaultTimeout`, `WithClientLogger`, `WithClientMetrics`, `WithKeepalive`, `WithGRPCDialOptions`).

- [ ] **Step 1: Write failing tests in `server_shutdown_test.go` and `client_test.go`**

Pin Review Focus item #1 in `client_test.go`:
```go
func TestClientDefaultBreakerIsolatesServices(t *testing.T) {
	// 启动两个真实本地测试服务 service-a（持续返回 Unavailable）和 service-b（返回 OK）
	// Client 配置 WithDefaultBreaker(breaker.WithFailureThreshold(1), breaker.WithTimeout(time.Hour))
	// service-a 失败一次触发熔断 -> 再次调用 service-a 返回 ErrCircuitOpen
	// 立即调用 service-b 必须返回 nil（不能受 service-a 熔断影响）
}
```
Also test:
- `RegisterService[gt.TestServiceServer](srv, gt.RegisterTestServiceServer, impl, WithServiceName("demo.Svc"))` registers on gRPC server, marks health `SERVING`, and publishes to `naming.Registrar`; `Shutdown(ctx)` marks health `NOT_SERVING`, deregisters, respects drain delay, and honors `ctx.Done()`.
- `Client.DialAddress("127.0.0.1:PORT")` and `Client.DialAddress("dns:///localhost:PORT")` work without a `Discovery` backend (K8s Headless Service / direct address pattern).
- `Client.Conn` caches, deduplicates concurrent dials, self-heals externally closed (`connectivity.Shutdown`) connections, and handles `Remove` racing with in-flight dial.
- `Client` with `WithTLS(nil)` fails fast with `ErrNilTransportCredentials`.

- [ ] **Step 2: Run tests to verify failure**

Run: `cd rpc && GOWORK=off go test . ./balancer -count=1`
Expected: FAIL.

- [ ] **Step 3: Implement unified `server.go`, `client.go`, `options.go`, clean `balancer_test.go`, remove legacy files, and tidy root `go.mod`**

Ensure `RegisterService[T]` works with both `NewServer()` (no registry -> local-only) and `NewServer(WithRegistry(reg))` (defers `Registrar.Register` until `ServeListener(lis)` resolves the real bound/advertise address, or registers immediately if already serving, and stores `naming.Registration` handles for parallel `Deregister` during `Shutdown`).
Ensure `NewClient` requires explicit `WithTLS(creds)` or `WithInsecure()` (returning `ErrNoTransportSecurity` otherwise); `Client.Conn` builds per-service Unary (`ClientLogging` -> `ClientMetrics` -> `ClientTimeout` -> `Retry` -> per-service `Breaker`) and Stream (`StreamClientLogging` -> `StreamClientMetrics`, NO `ClientTimeout`) interceptor chains, keeping `DialAddress` independent of `Discovery`.

- [ ] **Step 4: Run root module verification and verify zero forbidden dependencies in `go.mod`**

Run:
```bash
cd rpc && GOWORK=off go mod tidy && GOWORK=off go vet ./... && GOWORK=off go build ./... && GOWORK=off go test -race ./... -count=1
! grep -E 'etcd|consul|nacos|k8s\.io|uber\.org/zap|pkg/errors|goairix/registry' go.mod
```
Expected: All pass and `grep` finds zero forbidden dependencies in root `go.mod`.

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat!(rpc): unify Server/Client APIs, generic RegisterService, per-service breaker, and zero-registry root module"
```

---

### Task 6: Independent Submodule `naming/consul` (`github.com/goairix/rpc/naming/consul`)

**Files:**
- Create: `naming/consul/go.mod`
- Create: `naming/consul/backend.go`, `naming/consul/registration.go`, `naming/consul/discovery.go`
- Create: `naming/consul/backend_test.go`

**Interfaces:**
- Consumes: `github.com/goairix/rpc/naming`, `github.com/hashicorp/consul/api`
- Produces:
  - `type Config struct { Address, Scheme, Datacenter, Token, Namespace string; TLS *tls.Config; TTL time.Duration; PassingOnly bool; WaitTime time.Duration; Logger *slog.Logger }`
  - `New(cfg Config) (*Backend, error)` implementing `naming.Registrar` and `naming.Discovery`.

- [ ] **Step 1: Create `naming/consul/go.mod` and write failing tests using local `httptest.NewServer` Consul HTTP stub**

Pin Review Focus item #5 (`TestConsulWatcherCancelAndConcurrentClose`) plus:
- `Register` sends `PUT /v1/agent/service/register` with TTL check, runs periodic `PUT /v1/agent/check/pass/...` heartbeat, and `Deregister` sends `PUT /v1/agent/service/deregister/...` and stops heartbeat.
- `GetInstances` and `Watch` query `GET /v1/health/service/<name>?passing=true&index=<lastIndex>`, parse `Address`/`Port`, `Weights.Passing` (or `Meta["weight"]`), `Tags`, `Meta` -> `naming.Instance`, and push updates on `X-Consul-Index` change.
- Invalid config (empty `Address` when no default) or unreachable agent error handling.

- [ ] **Step 2: Run tests to verify failure**

Run: `cd rpc/naming/consul && GOWORK=off go test ./... -count=1`
Expected: FAIL.

- [ ] **Step 3: Implement `naming/consul/backend.go`, `registration.go`, `discovery.go`**

Split `Address` via `net.SplitHostPort` for Consul `ServiceAddress`/`ServicePort`; run TTL renewal at `TTL/2` bound to registration context; use Consul Blocking Query (`WaitIndex`, `WaitTime`) in `Watcher.Next(ctx)` with exponential backoff on transient HTTP errors.

- [ ] **Step 4: Run vet, build, and race tests**

Run: `cd rpc/naming/consul && GOWORK=off go mod tidy && GOWORK=off go vet ./... && GOWORK=off go build ./... && GOWORK=off go test -race ./... -count=1`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add naming/consul/
git commit -m "feat(naming/consul): add Consul registrar and discovery submodule"
```

---

### Task 7: Independent Submodule `naming/nacos` (`github.com/goairix/rpc/naming/nacos`)

**Files:**
- Create: `naming/nacos/go.mod`
- Create: `naming/nacos/backend.go`, `naming/nacos/registration.go`, `naming/nacos/discovery.go`
- Create: `naming/nacos/backend_test.go`

**Interfaces:**
- Consumes: `github.com/goairix/rpc/naming`, `github.com/nacos-group/nacos-sdk-go/v2`
- Produces:
  - `type ServerAddr struct { Host string; Port uint64; Scheme, ContextPath string }`
  - `type Config struct { Servers []ServerAddr; NamespaceID, GroupName, ClusterName, Username, Password, AccessKey, SecretKey string; Timeout time.Duration; LogDir, CacheDir, LogLevel string; Logger *slog.Logger }`
  - `New(cfg Config) (*Backend, error)` implementing `naming.Registrar` and `naming.Discovery` (with internal narrow `namingClient` interface for deterministic fake tests).

- [ ] **Step 1: Create `naming/nacos/go.mod` and write failing unit tests with fake `namingClient`**

Pin Review Focus item #5 (`TestNacosWatcherCancelAndConcurrentClose`) plus:
- `Register` calls `RegisterInstance` (`Ephemeral: true`, `Enable: true`, `Healthy: true`, `Weight`, `Metadata`), `Update` re-registers updated metadata, `Deregister` calls `DeregisterInstance`.
- `GetInstances` calls `SelectInstances(HealthyOnly: true)` and maps `InstanceId`/`Ip:Port`/`Weight`/`Metadata` cleanly.
- `Watch` calls `Subscribe`, delivers coalesced snapshots via `Next(ctx)`, and invokes `Unsubscribe` cleanly on `Close()` / context cancellation.
- Default `LogDir`/`CacheDir` uses an isolated temp directory when unset (never litters `./tmp/nacos` in CWD) and is cleaned up on `Close()`.

- [ ] **Step 2: Run tests to verify failure**

Run: `cd rpc/naming/nacos && GOWORK=off go test ./... -count=1`
Expected: FAIL.

- [ ] **Step 3: Implement `naming/nacos/backend.go`, `registration.go`, `discovery.go`**

Wrap `clients.NewNamingClient` behind `namingClient` interface; set `NotLoadCacheAtStart: true` by default; map Nacos `float64` weight safely to positive `int` (rounding/defaulting to `100` when `<= 0`).

- [ ] **Step 4: Run vet, build, and race tests**

Run: `cd rpc/naming/nacos && GOWORK=off go mod tidy && GOWORK=off go vet ./... && GOWORK=off go build ./... && GOWORK=off go test -race ./... -count=1`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add naming/nacos/
git commit -m "feat(naming/nacos): add Nacos v2 registrar and discovery submodule"
```

---

### Task 8: Independent Read-Only Submodule `naming/k8s` (`github.com/goairix/rpc/naming/k8s`)

**Files:**
- Create: `naming/k8s/go.mod`
- Create: `naming/k8s/discovery.go`
- Create: `naming/k8s/discovery_test.go`

**Interfaces:**
- Consumes: `github.com/goairix/rpc/naming`, `k8s.io/client-go`, `k8s.io/api/discovery/v1`
- Produces:
  - `type Config struct { Client kubernetes.Interface; RestConfig *rest.Config; Namespace string; DefaultPortName string; WeightAnnotation string; Logger *slog.Logger }`
  - `New(cfg Config) (*Discovery, error)` implementing `naming.Discovery` ONLY (compile-time check `var _ naming.Discovery = (*Discovery)(nil)`).

- [ ] **Step 1: Create `naming/k8s/go.mod` and write failing tests using `k8s.io/client-go/kubernetes/fake`**

Pin Review Focus item #4 (`TestK8sEndpointSliceFiltersUnreadyTerminatingAndMatchesPort`):
- Slice with 3 endpoints: (1) `Ready=true`, (2) `Ready=false`, (3) `Ready=true, Terminating=true`, plus 2 ports (`http:8080`, `grpc:9000`) and `DefaultPortName: "grpc"` -> only endpoint (1) on port `9000` is emitted.
- Multi-slice service (2 `EndpointSlice` objects for the same `kubernetes.io/service-name` label) merges endpoints accurately on add/modify/delete watch events.
- Zone (`endpoint.Zone`) and weight annotation (`rpc.goairix.io/weight` or configured `WeightAnnotation`) populate `Instance.Metadata["zone"]` and `Instance.Weight`.
- Watcher `Close()` / context cancel exits cleanly under `-race`.

- [ ] **Step 2: Run tests to verify failure**

Run: `cd rpc/naming/k8s && GOWORK=off go test ./... -count=1`
Expected: FAIL.

- [ ] **Step 3: Implement `naming/k8s/discovery.go`**

Watch `client.DiscoveryV1().EndpointSlices(namespace)` filtered by label selector `discoveryv1.LabelServiceName + "=" + serviceName` using List(ResourceVersion) -> Watch(ResourceVersion) with automatic relist on `410 Gone` (requiring only `endpointslices: get/list/watch` RBAC); maintain per-slice map `sliceName -> []naming.Instance` so multi-slice updates/deletes stay exact; construct `net.JoinHostPort(addr, strconv.Itoa(int(port)))` (IPv6-safe).

- [ ] **Step 4: Run vet, build, and race tests**

Run: `cd rpc/naming/k8s && GOWORK=off go mod tidy && GOWORK=off go vet ./... && GOWORK=off go build ./... && GOWORK=off go test -race ./... -count=1`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add naming/k8s/
git commit -m "feat(naming/k8s): add read-only EndpointSlice discovery submodule"
```

---

### Task 9: Optional Adapter Submodule `naming/registry` (`github.com/goairix/rpc/naming/registry`)

**Files:**
- Create: `naming/registry/go.mod`
- Create: `naming/registry/adapter.go`, `naming/registry/adapter_test.go`

**Interfaces:**
- Consumes: `github.com/goairix/rpc/naming`, `github.com/goairix/registry`
- Produces:
  - `NewRegistrar(r registry.Registrar, namespace string) naming.Registrar`
  - `NewDiscovery(d registry.Discovery, namespace string) naming.Discovery`

- [ ] **Step 1: Create `naming/registry/go.mod` and write failing adapter tests**

Test bidirectional mapping of `naming.Instance` <-> `registry.Instance` (`ID`, `ServiceName`/`Name`, `Address`, `Version`, `Env`, `Weight`, `Status`, `Tags`, `Metadata`/`Properties`, `RegisterTime`/`RegisteredAt`), `OnChange` callback forwarding, `Update`/`Deregister` (`Revoke`), and `Discovery.GetInstances` + `Discovery.Watch` bridging `registry.Subscription`.

- [ ] **Step 2: Run tests to verify failure**

Run: `cd rpc/naming/registry && GOWORK=off go test ./... -count=1`
Expected: FAIL.

- [ ] **Step 3: Implement `naming/registry/adapter.go`**

Translate `Scope{Namespace, Protocol: registry.GRPC, Name: serviceName}` cleanly without leaking subscriptions or goroutines.

- [ ] **Step 4: Run vet, build, and race tests**

Run: `cd rpc/naming/registry && GOWORK=off go mod tidy && GOWORK=off go vet ./... && GOWORK=off go build ./... && GOWORK=off go test -race ./... -count=1`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add naming/registry/
git commit -m "feat(naming/registry): add goairix/registry adapter submodule"
```

---

### Task 10: Multi-Module CI/Release Workflows, Documentation (`MIGRATION.md`, `README.md`, `AGENTS.md`), and Monorepo Alignment

**Files:**
- Create: `.github/workflows/ci.yml`
- Modify: `.github/workflows/release.yml`, `.github/scripts/release.sh`, `.github/scripts/release_test.sh`
- Create: `MIGRATION.md`
- Modify: `README.md`, `AGENTS.md`
- Modify (monorepo root, if user wants workspace synced in same pass): `../go.work`, `../app/...`, `../example-order/...`, `../example-user/...`

**Interfaces:**
- Consumes: All modules from Tasks 1–9.
- Produces:
  - Multi-module CI matrix testing `.` and `naming/{etcd,consul,nacos,k8s,registry}`.
  - `release.sh` supporting both `v1.0.0` (root) and `naming/<backend>/v1.0.0` (submodules), with unit tests in `release_test.sh`.
  - Complete `MIGRATION.md` mapping every `v0.3.x` symbol/option to its `v1.0.0` equivalent.

- [ ] **Step 1: Extend `.github/scripts/release_test.sh` with submodule tag test cases (`naming/etcd/v1.0.0`, `naming/consul/v1.0.0-rc.1`)**

Verify `release_test.sh` fails before updating `release.sh`.

- [ ] **Step 2: Update `.github/scripts/release.sh`, `.github/workflows/release.yml`, and add `.github/workflows/ci.yml`**

In `release.sh`: parse optional `<subdir>/` prefix from `TAG`, resolve `<subdir>/go.mod`, compute `PREVIOUS_TAG` scoped to the same tag prefix, and run `go vet` / `go test -race` inside `<subdir>`.

- [ ] **Step 3: Run `bash .github/scripts/release_test.sh` and verify all modules pass full verification**

Run across all 6 modules:
```bash
for dir in . naming/etcd naming/consul naming/nacos naming/k8s naming/registry; do
  (cd "/Users/dysodeng/project/go/cloud/microservices/rpc/$dir" && GOWORK=off go vet ./... && GOWORK=off go test -race -count=1 ./...)
done
```
Expected: All 6 modules PASS with 0 races and 0 vet warnings.

- [ ] **Step 4: Write `MIGRATION.md` and update `README.md` and `AGENTS.md`**

Document exact `v0.3.x -> v1.0.0` migration examples (Server/LocalServer -> `NewServer` + `RegisterService[T]`, ServiceDiscovery+ClientPool -> `NewClient`, custom error codes -> `NewBusiness` + `ErrorInfo`, `logger.Init` -> `WithLogger(slog.Logger)`, submodule imports `github.com/goairix/rpc/naming/<backend>`).

- [ ] **Step 5: Align monorepo consumers (`../go.work`, `../app`, `../example-order`, `../example-user`) and run monorepo build/test check**

Update `go.work` to include new submodules, migrate `app`/`example-order`/`example-user` imports to v1.0 APIs, and run `go test ./app/internal/di/... ./example-order/internal/di/provider/...`.

- [ ] **Step 6: Commit**

```bash
git add .github/ MIGRATION.md README.md AGENTS.md
git commit -m "ci,docs: support multi-module CI/release workflows and add v1.0 GA migration guide"
```

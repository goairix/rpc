package etcd

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/dysodeng/rpc/config"
	"github.com/dysodeng/rpc/metadata"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestEtcdRegistrationLifecycleIntegration(t *testing.T) {
	endpoint := os.Getenv("ETCD_INTEGRATION_ENDPOINT")
	if endpoint == "" {
		t.Skip("ETCD_INTEGRATION_ENDPOINT is not set")
	}

	namespace := fmt.Sprintf(
		"codex-registration-integration-%d",
		time.Now().UnixNano(),
	)
	serviceName := "observability.TraceIngestionService"
	serviceAddress := "10.0.6.131:3000"
	prefix := fmt.Sprintf("/%s/%s/", namespace, serviceName)

	registryValue, err := NewEtcdRegistry(
		&config.ServerConfig{
			ServiceAddr: serviceAddress,
			EtcdConfig: config.EtcdConfig{
				Endpoints: []string{endpoint},
				Namespace: namespace,
			},
		},
		WithRegistryLease(2),
		WithRegistryEtcdDialTimeout(time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	registry := registryValue.(*etcd)
	defer func() {
		if err := registry.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	}()

	inspector, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{endpoint},
		DialTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := inspector.Close(); err != nil {
			t.Errorf("inspector Close() error = %v", err)
		}
	}()

	registerMeta := metadata.ServiceRegisterMetadata{
		ServiceName: serviceName,
		Version:     "v1.0.0",
		Tags:        []string{"integration"},
	}
	if err := registry.Register(serviceName, registerMeta); err != nil {
		t.Fatal(err)
	}
	for range 20 {
		if err := registry.Register(serviceName, registerMeta); err != nil {
			t.Fatal(err)
		}
	}

	instanceValue, ok := registry.services.Load(serviceName)
	if !ok {
		t.Fatal("registered service was not stored")
	}
	instance := instanceValue.(*serviceRegistryInstance)
	initialLease := instance.currentLease()
	initial := waitForEtcdKeyCount(t, inspector, prefix, 1)
	initialKey := string(initial.Kvs[0].Key)
	var initialMeta metadata.ServiceMetadata
	if err := initialMeta.Unmarshal(initial.Kvs[0].Value); err != nil {
		t.Fatal(err)
	}

	revokeCtx, revokeCancel := context.WithTimeout(
		context.Background(),
		time.Second,
	)
	_, err = inspector.Revoke(revokeCtx, initialLease)
	revokeCancel()
	if err != nil {
		t.Fatal(err)
	}

	recovered := waitForEtcdKeyCount(t, inspector, prefix, 1)
	var recoveredMeta metadata.ServiceMetadata
	if err := recoveredMeta.Unmarshal(recovered.Kvs[0].Value); err != nil {
		t.Fatal(err)
	}
	if recoveredKey := string(recovered.Kvs[0].Key); recoveredKey != initialKey {
		t.Fatalf(
			"recovered key = %q, want original key %q",
			recoveredKey,
			initialKey,
		)
	}
	if recoveredMeta.InstanceID != initialMeta.InstanceID {
		t.Fatalf(
			"recovered instance ID = %q, want %q",
			recoveredMeta.InstanceID,
			initialMeta.InstanceID,
		)
	}
	if recoveredMeta.Address != serviceAddress {
		t.Fatalf(
			"recovered address = %q, want %q",
			recoveredMeta.Address,
			serviceAddress,
		)
	}
	if recoveredLease := instance.currentLease(); recoveredLease == initialLease {
		t.Fatalf(
			"recovered lease = %d, want a lease different from %d",
			recoveredLease,
			initialLease,
		)
	}

	if err := registry.Unregister(serviceName); err != nil {
		t.Fatal(err)
	}
	waitForEtcdKeyCount(t, inspector, prefix, 0)
}

func TestEtcdBuildersInitializeIndependently(t *testing.T) {
	endpoint := os.Getenv("ETCD_INTEGRATION_ENDPOINT")
	if endpoint == "" {
		t.Skip("ETCD_INTEGRATION_ENDPOINT is not set")
	}

	first := NewEtcdBuilder(&config.EtcdConfig{
		Endpoints: []string{endpoint},
		Namespace: "builder-first",
	})
	defer func() {
		if err := first.Close(); err != nil {
			t.Errorf("first builder Close() error = %v", err)
		}
	}()
	second := NewEtcdBuilder(&config.EtcdConfig{
		Endpoints: []string{endpoint},
		Namespace: "builder-second",
	})
	defer func() {
		if err := second.Close(); err != nil {
			t.Errorf("second builder Close() error = %v", err)
		}
		if err := second.Close(); err != nil {
			t.Errorf("second builder repeated Close() error = %v", err)
		}
	}()

	if first.kv == nil {
		t.Fatal("first builder has nil etcd client")
	}
	if second.kv == nil {
		t.Fatal("second builder has nil etcd client")
	}
	if first.kv == second.kv {
		t.Fatal("builders unexpectedly share an etcd client")
	}
}

func waitForEtcdKeyCount(
	t *testing.T,
	client *clientv3.Client,
	prefix string,
	want int,
) *clientv3.GetResponse {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var lastCount int
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		response, err := client.Get(ctx, prefix, clientv3.WithPrefix())
		cancel()
		if err == nil {
			lastCount = len(response.Kvs)
			if lastCount == want {
				return response
			}
		} else {
			lastErr = err
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf(
		"etcd key count under %q = %d, want %d (last error: %v)",
		prefix,
		lastCount,
		want,
		lastErr,
	)
	return nil
}

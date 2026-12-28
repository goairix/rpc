package k8s

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/goairix/rpc/naming"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func ptr[T any](v T) *T { return &v }

func TestK8sEndpointSliceFiltersUnreadyTerminatingAndMatchesPort(t *testing.T) {
	cs := fake.NewSimpleClientset(&discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "orders-slice-1",
			Namespace:       "prod",
			ResourceVersion: "1",
			Labels:          map[string]string{discoveryv1.LabelServiceName: "orders"},
			Annotations:     map[string]string{"rpc.goairix.io/weight": "60"},
		},
		Ports: []discoveryv1.EndpointPort{
			{Name: ptr("http"), Port: ptr[int32](8080), Protocol: ptr(corev1.ProtocolTCP)},
			{Name: ptr("grpc"), Port: ptr[int32](9000), Protocol: ptr(corev1.ProtocolTCP)},
		},
		Endpoints: []discoveryv1.Endpoint{
			{
				Addresses:  []string{"10.244.0.10"},
				Conditions: discoveryv1.EndpointConditions{Ready: ptr(true)},
				Zone:       ptr("cn-east-1a"),
				NodeName:   ptr("node-1"),
			},
			{
				Addresses:  []string{"10.244.0.11"},
				Conditions: discoveryv1.EndpointConditions{Ready: ptr(false)},
			},
			{
				Addresses:  []string{"10.244.0.12"},
				Conditions: discoveryv1.EndpointConditions{Ready: ptr(true), Terminating: ptr(true)},
			},
		},
	})

	d, err := New(Config{
		Client:          cs,
		Namespace:       "prod",
		DefaultPortName: "grpc",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	w, err := d.Watch(ctx, "orders")
	if err != nil {
		t.Fatal(err)
	}

	snap1, err := w.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap1) != 1 {
		t.Fatalf("snap1 len = %d, want 1: %+v", len(snap1), snap1)
	}
	if snap1[0].Address != "10.244.0.10:9000" || snap1[0].Weight != 60 || snap1[0].Metadata["zone"] != "cn-east-1a" || snap1[0].Status != naming.StatusUp {
		t.Fatalf("snap1[0] = %+v", snap1[0])
	}

	// 新增第二个 EndpointSlice（多 slice 合并）
	_, err = cs.DiscoveryV1().EndpointSlices("prod").Create(ctx, &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "orders-slice-2",
			Namespace:       "prod",
			ResourceVersion: "2",
			Labels:          map[string]string{discoveryv1.LabelServiceName: "orders"},
		},
		Ports: []discoveryv1.EndpointPort{
			{Name: ptr("grpc"), Port: ptr[int32](9001), Protocol: ptr(corev1.ProtocolTCP)},
		},
		Endpoints: []discoveryv1.Endpoint{
			{
				Addresses:  []string{"10.244.0.20"},
				Conditions: discoveryv1.EndpointConditions{Ready: ptr(true)},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	snap2, err := w.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap2) != 2 {
		t.Fatalf("snap2 len = %d, want 2: %+v", len(snap2), snap2)
	}

	// 删除第一个 slice -> 仅剩第二个 slice 实例
	if err := cs.DiscoveryV1().EndpointSlices("prod").Delete(ctx, "orders-slice-1", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	snap3, err := w.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap3) != 1 || snap3[0].Address != "10.244.0.20:9001" {
		t.Fatalf("snap3 = %+v, want only 10.244.0.20:9001", snap3)
	}

	// 并发重复 Close 不应竞态
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = w.Close()
			_ = d.Close()
		}()
	}
	wg.Wait()
}

func TestK8sRejectsInvalidDNS1035ServiceName(t *testing.T) {
	d, err := New(Config{Client: fake.NewSimpleClientset(), Namespace: "prod"})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	for _, bad := range []string{"BadUpper", "a_b", "a;b", "a..b"} {
		if _, err := d.GetInstances(context.Background(), bad); err == nil {
			t.Fatalf("GetInstances(%q) succeeded, want error", bad)
		}
		if _, err := d.Watch(context.Background(), bad); err == nil {
			t.Fatalf("Watch(%q) succeeded, want error", bad)
		}
	}
}

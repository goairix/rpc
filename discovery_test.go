package rpc

import (
	"testing"
	"time"

	grpcResolver "google.golang.org/grpc/resolver"
)

type recordingResolverBuilder struct {
	built chan struct{}
}

func (b *recordingResolverBuilder) Build(
	grpcResolver.Target,
	grpcResolver.ClientConn,
	grpcResolver.BuildOptions,
) (grpcResolver.Resolver, error) {
	select {
	case b.built <- struct{}{}:
	default:
	}
	return noOpResolver{}, nil
}

func (*recordingResolverBuilder) Scheme() string {
	return "provided-resolver-test"
}

type noOpResolver struct{}

func (noOpResolver) ResolveNow(grpcResolver.ResolveNowOptions) {}
func (noOpResolver) Close()                                    {}

func TestServiceDiscoveryUsesProvidedResolverBuilder(t *testing.T) {
	builder := &recordingResolverBuilder{built: make(chan struct{}, 1)}
	discovery := NewServiceDiscovery(builder)
	conn, err := discovery.ServiceConn("users")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	}()

	conn.Connect()
	select {
	case <-builder.built:
	case <-time.After(time.Second):
		t.Fatal("provided resolver builder was not used")
	}
}

var _ grpcResolver.Builder = (*recordingResolverBuilder)(nil)
var _ grpcResolver.Resolver = noOpResolver{}

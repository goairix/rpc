package rpc

import (
	"context"
	"crypto/x509"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	grpcResolver "google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
)

type recordingResolverBuilder struct {
	built chan string
}

func (b *recordingResolverBuilder) Build(
	target grpcResolver.Target,
	_ grpcResolver.ClientConn,
	_ grpcResolver.BuildOptions,
) (grpcResolver.Resolver, error) {
	select {
	case b.built <- target.Endpoint():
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
	builder := &recordingResolverBuilder{built: make(chan string, 1)}
	discovery := NewServiceDiscovery(builder)
	const name = "users#blue?version=1%25"
	conn, err := discovery.ServiceConn(name)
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
	case got := <-builder.built:
		if got != name {
			t.Fatalf("resolver received %q, want %q", got, name)
		}
	case <-time.After(time.Second):
		t.Fatal("provided resolver builder was not used")
	}
}

func TestServiceDiscoveryTLS(t *testing.T) {
	srv := grpc.NewServer()
	healthpb.RegisterHealthServer(srv, health.NewServer())
	ts := httptest.NewUnstartedServer(srv)
	ts.EnableHTTP2 = true
	ts.StartTLS()
	t.Cleanup(ts.Close)
	roots := x509.NewCertPool()
	roots.AddCert(ts.Certificate())
	creds := credentials.NewClientTLSFromCert(roots, "127.0.0.1")
	for name, option := range map[string]ServiceDiscoveryOption{
		"credentials": WithServiceDiscoveryGrpcDialTransportCredentials(&creds),
		"dial option": WithServiceDiscoveryGrpcDialOption(grpc.WithTransportCredentials(creds)),
	} {
		t.Run(name, func(t *testing.T) {
			builder := manual.NewBuilderWithScheme("tls-test")
			builder.InitialState(grpcResolver.State{Endpoints: []grpcResolver.Endpoint{
				{Addresses: []grpcResolver.Address{{Addr: ts.Listener.Addr().String()}}},
			}})
			conn, err := NewServiceDiscovery(builder).ServiceConn("users", option)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if _, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

var _ grpcResolver.Builder = (*recordingResolverBuilder)(nil)
var _ grpcResolver.Resolver = noOpResolver{}

func TestServiceDiscoveryValidationAndStrictTLS(t *testing.T) {
	if _, err := NewServiceDiscovery(nil).ServiceConn("users"); !errors.Is(err, ErrNilResolverBuilder) {
		t.Fatalf("nil builder err = %v, want ErrNilResolverBuilder", err)
	}

	builder := &recordingResolverBuilder{built: make(chan string, 1)}
	d := NewServiceDiscovery(builder)
	for _, bad := range []string{"", " ", "a/b", ".."} {
		if _, err := d.ServiceConn(bad); !errors.Is(err, ErrInvalidServiceName) {
			t.Errorf("ServiceConn(%q) err = %v, want ErrInvalidServiceName", bad, err)
		}
	}

	if _, err := d.ServiceConn("users", WithServiceDiscoveryTLS(nil)); !errors.Is(err, ErrNilTransportCredentials) {
		t.Fatalf("WithServiceDiscoveryTLS(nil) err = %v, want ErrNilTransportCredentials", err)
	}
}

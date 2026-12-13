package rpc

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"google.golang.org/grpc"
)

var (
	// ErrClientPoolClosed is returned when Get is called on a closed ClientPool.
	ErrClientPoolClosed = errors.New("rpc: client pool is closed")
	// ErrInvalidServiceName is returned when serviceName is empty or malformed.
	ErrInvalidServiceName = errors.New("rpc: invalid service name")
	// ErrNilDiscovery is returned when ClientPool is created without a ServiceDiscovery backend.
	ErrNilDiscovery = errors.New("rpc: nil service discovery")
)

// ClientPool caches and reuses *grpc.ClientConn instances keyed by discovery service name,
// and closes every cached connection on Close.
type ClientPool interface {
	// Get returns a cached *grpc.ClientConn for serviceName, creating one lazily on first access.
	Get(serviceName string, opts ...ServiceDiscoveryOption) (*grpc.ClientConn, error)
	// Remove evicts and closes the cached connection for serviceName, if present.
	Remove(serviceName string) error
	// Close closes all cached connections. Subsequent Get calls return ErrClientPoolClosed.
	Close() error
}

type clientPool struct {
	discovery   ServiceDiscovery
	defaultOpts []ServiceDiscoveryOption

	mu       sync.RWMutex
	conns    map[string]*grpc.ClientConn
	closed   bool
	closeErr error
}

// NewClientPool creates a thread-safe connection pool backed by discovery.
// Any defaultOpts are applied before per-call options on first connection creation.
func NewClientPool(discovery ServiceDiscovery, defaultOpts ...ServiceDiscoveryOption) ClientPool {
	return &clientPool{
		discovery:   discovery,
		defaultOpts: slices.Clone(defaultOpts),
		conns:       make(map[string]*grpc.ClientConn),
	}
}

func validateServiceName(serviceName string) error {
	if strings.TrimSpace(serviceName) == "" ||
		serviceName != strings.TrimSpace(serviceName) ||
		strings.ContainsAny(serviceName, "/ \t\r\n") ||
		serviceName == "." || serviceName == ".." {
		return fmt.Errorf("%w: %q", ErrInvalidServiceName, serviceName)
	}
	return nil
}

func (p *clientPool) Get(serviceName string, opts ...ServiceDiscoveryOption) (*grpc.ClientConn, error) {
	if err := validateServiceName(serviceName); err != nil {
		return nil, err
	}

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, ErrClientPoolClosed
	}
	if conn, ok := p.conns[serviceName]; ok {
		p.mu.RUnlock()
		return conn, nil
	}
	p.mu.RUnlock()

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, ErrClientPoolClosed
	}
	if conn, ok := p.conns[serviceName]; ok {
		return conn, nil
	}
	if p.discovery == nil {
		return nil, ErrNilDiscovery
	}
	merged := make([]ServiceDiscoveryOption, 0, len(p.defaultOpts)+len(opts))
	merged = append(merged, p.defaultOpts...)
	merged = append(merged, opts...)
	conn, err := p.discovery.ServiceConn(serviceName, merged...)
	if err != nil {
		return nil, err
	}
	p.conns[serviceName] = conn
	return conn, nil
}

func (p *clientPool) Remove(serviceName string) error {
	p.mu.Lock()
	conn, ok := p.conns[serviceName]
	if ok {
		delete(p.conns, serviceName)
	}
	p.mu.Unlock()
	if !ok || conn == nil {
		return nil
	}
	return conn.Close()
}

func (p *clientPool) Close() error {
	p.mu.Lock()
	if p.closed {
		err := p.closeErr
		p.mu.Unlock()
		return err
	}
	p.closed = true
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()

	var errs []error
	for name, conn := range conns {
		if conn == nil {
			continue
		}
		if err := conn.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close %s: %w", name, err))
		}
	}
	err := errors.Join(errs...)
	p.mu.Lock()
	p.closeErr = err
	p.mu.Unlock()
	return err
}

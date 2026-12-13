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

type dialCall struct {
	done chan struct{}
	conn *grpc.ClientConn
	err  error
}

type clientPool struct {
	discovery   ServiceDiscovery
	defaultOpts []ServiceDiscoveryOption

	mu        sync.RWMutex
	conns     map[string]*grpc.ClientConn
	inFlight  map[string]*dialCall
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

// NewClientPool creates a thread-safe connection pool backed by discovery.
// Any defaultOpts are applied before per-call options on first connection creation.
func NewClientPool(discovery ServiceDiscovery, defaultOpts ...ServiceDiscoveryOption) ClientPool {
	return &clientPool{
		discovery:   discovery,
		defaultOpts: slices.Clone(defaultOpts),
		conns:       make(map[string]*grpc.ClientConn),
		inFlight:    make(map[string]*dialCall),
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

	// Fast path under read lock.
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

	// Slow path: deduplicate concurrent dials per serviceName without holding the lock across ServiceConn.
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, ErrClientPoolClosed
	}
	if conn, ok := p.conns[serviceName]; ok {
		p.mu.Unlock()
		return conn, nil
	}
	if p.discovery == nil {
		p.mu.Unlock()
		return nil, ErrNilDiscovery
	}
	if call, ok := p.inFlight[serviceName]; ok {
		p.mu.Unlock()
		<-call.done
		return call.conn, call.err
	}
	call := &dialCall{done: make(chan struct{})}
	p.inFlight[serviceName] = call
	p.mu.Unlock()

	merged := make([]ServiceDiscoveryOption, 0, len(p.defaultOpts)+len(opts))
	merged = append(merged, p.defaultOpts...)
	merged = append(merged, opts...)

	completed := false
	defer func() {
		if !completed {
			p.mu.Lock()
			delete(p.inFlight, serviceName)
			call.err = errors.New("rpc: service discovery panicked")
			close(call.done)
			p.mu.Unlock()
		}
	}()

	conn, err := p.discovery.ServiceConn(serviceName, merged...)

	p.mu.Lock()
	delete(p.inFlight, serviceName)
	if err == nil && p.closed {
		call.err = ErrClientPoolClosed
		close(call.done)
		completed = true
		p.mu.Unlock()
		_ = conn.Close()
		return nil, ErrClientPoolClosed
	}
	if err == nil {
		p.conns[serviceName] = conn
	}
	call.conn, call.err = conn, err
	close(call.done)
	completed = true
	p.mu.Unlock()
	return conn, err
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
	p.closeOnce.Do(func() {
		p.mu.Lock()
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
		p.closeErr = errors.Join(errs...)
	})
	return p.closeErr
}

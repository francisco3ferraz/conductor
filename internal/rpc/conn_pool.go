// Package rpc holds the gRPC plumbing that masters and workers share.
package rpc

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
)

// ConnPool keeps one gRPC connection per address. A connection reconnects by
// itself after its peer goes down, so it stays in the pool until Close.
type ConnPool struct {
	creds credentials.TransportCredentials

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func NewConnPool(creds credentials.TransportCredentials) *ConnPool {
	return &ConnPool{creds: creds, conns: make(map[string]*grpc.ClientConn)}
}

func (p *ConnPool) Get(addr string) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if conn, ok := p.conns[addr]; ok {
		return conn, nil
	}

	// Calls fail while gRPC waits to redial, and by default that wait grows to
	// two minutes: too long to ignore a master or worker that has restarted.
	redial := backoff.DefaultConfig
	redial.MaxDelay = 2 * time.Second
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(p.creds),
		// Skips a DNS lookup for settings we don't publish. It can stall the
		// first call for seconds when the DNS server is slow.
		grpc.WithDisableServiceConfig(),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: redial, MinConnectTimeout: 20 * time.Second}),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to %s: %w", addr, err)
	}
	p.conns[addr] = conn
	return conn, nil
}

func (p *ConnPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var errs []error
	for addr, conn := range p.conns {
		if err := conn.Close(); err != nil {
			errs = append(errs, fmt.Errorf("failed to close connection to %s: %w", addr, err))
		}
	}
	clear(p.conns)
	return errors.Join(errs...)
}

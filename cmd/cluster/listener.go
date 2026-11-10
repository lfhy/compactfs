package clusterruntime

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

// HTTP shutdown excludes hijacked WebSocket sockets. This listener keeps them
// owned until the gateway closes, including connections accepted during stop.
type gatewayListener struct {
	net.Listener
	mu     sync.Mutex
	closed bool
	conns  map[*gatewayConn]struct{}
}

type gatewayConn struct {
	net.Conn
	owner *gatewayListener
	once  sync.Once
}

func (c *gatewayConn) Close() error {
	var err error
	c.once.Do(func() { err = c.Conn.Close(); c.owner.mu.Lock(); delete(c.owner.conns, c); c.owner.mu.Unlock() })
	return err
}

func (l *gatewayListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	wrapped := &gatewayConn{Conn: c, owner: l}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		_ = c.Close()
		return nil, net.ErrClosed
	}
	l.conns[wrapped] = struct{}{}
	l.mu.Unlock()
	return wrapped, nil
}

func (l *gatewayListener) Close() error {
	err := l.Listener.Close()
	l.mu.Lock()
	l.closed = true
	conns := make([]*gatewayConn, 0, len(l.conns))
	for c := range l.conns {
		conns = append(conns, c)
	}
	l.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	return err
}

// ServeListener owns all accepted connections, including WebSocket
// upgrades which net/http.Shutdown intentionally leaves open.
func ServeListener(ctx context.Context, raw net.Listener, handler http.Handler) error {
	listener := OwnListener(raw)
	defer listener.Close()
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	var err error
	select {
	case err = <-done:
	case <-ctx.Done():
	}
	stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if e := server.Shutdown(stop); e != nil {
		_ = server.Close()
		err = errors.Join(err, e)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// OwnListener wraps raw and owns every accepted connection, including WebSockets.
// The caller must close the returned listener.
func OwnListener(raw net.Listener) net.Listener {
	return &gatewayListener{Listener: raw, conns: make(map[*gatewayConn]struct{})}
}

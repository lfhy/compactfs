package nbd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"
)

type Device interface {
	Size() int64
	ReadOnly() bool
	ReadAt(context.Context, []byte, int64) (int, error)
	WriteAt(context.Context, []byte, int64) (int, error)
	Flush(context.Context) error
	Trim(context.Context, int64, int64) error
	Zero(context.Context, int64, int64, bool) error
}

type Export struct {
	Name   string
	Device Device
}

type Config struct {
	Exports          []Export
	Concurrency      int
	MaxRequest       uint32
	MaxConnections   int
	HandshakeTimeout time.Duration
}

type exported struct {
	Export
	// Acquired by the connection reader before dispatch. A barrier therefore
	// includes all earlier accepted requests, even workers not scheduled yet.
	barrier sync.RWMutex
}

type Stats struct {
	Connections int64 `json:"connections"`
	Requests    int64 `json:"requests"`
	ReadBytes   int64 `json:"read_bytes"`
	WriteBytes  int64 `json:"write_bytes"`
	Flushes     int64 `json:"flushes"`
	Trims       int64 `json:"trims"`
	Errors      int64 `json:"errors"`
}

type Server struct {
	exports     map[string]*exported
	order       []string
	config      Config
	slots       chan struct{}
	buffers     [26]sync.Pool
	mu          sync.Mutex
	connections map[net.Conn]struct{}
	active      atomic.Int64
	requests    atomic.Int64
	readBytes   atomic.Int64
	writeBytes  atomic.Int64
	flushes     atomic.Int64
	trims       atomic.Int64
	errors      atomic.Int64
}

func NewServer(cfg Config) (*Server, error) {
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 32
	}
	if cfg.MaxRequest == 0 {
		cfg.MaxRequest = 32 << 20
	}
	if cfg.MaxConnections == 0 {
		cfg.MaxConnections = 128
	}
	if cfg.HandshakeTimeout == 0 {
		cfg.HandshakeTimeout = 10 * time.Second
	}
	if cfg.Concurrency < 1 || cfg.Concurrency > 1024 || cfg.MaxConnections < 1 || cfg.HandshakeTimeout < 0 || cfg.MaxRequest < 512 || cfg.MaxRequest > 32<<20 || cfg.MaxRequest&(cfg.MaxRequest-1) != 0 {
		return nil, errors.New("invalid NBD concurrency, connection limit, timeout or request size (512..32MiB power of two)")
	}
	s := &Server{exports: make(map[string]*exported), config: cfg, slots: make(chan struct{}, cfg.Concurrency), connections: make(map[net.Conn]struct{})}
	for _, e := range cfg.Exports {
		if e.Device == nil || e.Device.Size() <= 0 || e.Device.Size()%512 != 0 || len(e.Name) > 4096 || strings.ContainsRune(e.Name, 0) || !utf8.ValidString(e.Name) {
			return nil, errors.New("invalid NBD export")
		}
		if _, ok := s.exports[e.Name]; ok {
			return nil, errors.New("duplicate NBD export")
		}
		s.exports[e.Name] = &exported{Export: e}
		s.order = append(s.order, e.Name)
	}
	if len(s.exports) == 0 {
		return nil, errors.New("NBD needs at least one export")
	}
	return s, nil
}

func (s *Server) Stats() Stats {
	return Stats{s.active.Load(), s.requests.Load(), s.readBytes.Load(), s.writeBytes.Load(), s.flushes.Load(), s.trims.Load(), s.errors.Load()}
}

// Serve owns its listeners until cancellation or an accept error. Shutdown
// closes transports, then waits for every dispatched storage operation.
func (s *Server) Serve(ctx context.Context, listeners ...net.Listener) error {
	if len(listeners) == 0 {
		return errors.New("NBD needs a listener")
	}
	var accepts, clients sync.WaitGroup
	errorsCh := make(chan error, len(listeners))
	for _, ln := range listeners {
		if ln == nil {
			return errors.New("nil NBD listener")
		}
		accepts.Add(1)
		go func(ln net.Listener) {
			defer accepts.Done()
			for {
				conn, err := ln.Accept()
				if err != nil {
					errorsCh <- err
					return
				}
				s.mu.Lock()
				if len(s.connections) >= s.config.MaxConnections {
					s.mu.Unlock()
					_ = conn.Close()
					continue
				}
				s.connections[conn] = struct{}{}
				s.mu.Unlock()
				s.active.Add(1)
				clients.Add(1)
				go func() {
					defer clients.Done()
					defer conn.Close()
					defer func() { s.mu.Lock(); delete(s.connections, conn); s.mu.Unlock(); s.active.Add(-1) }()
					if tcp, ok := conn.(*net.TCPConn); ok {
						_ = tcp.SetNoDelay(true)
					}
					_ = conn.SetDeadline(time.Now().Add(s.config.HandshakeTimeout))
					e, err := s.negotiate(conn)
					if err != nil {
						return
					}
					_ = conn.SetDeadline(time.Time{})
					s.transmit(ctx, conn, e)
				}()
			}
		}(ln)
	}
	var result error
	select {
	case <-ctx.Done():
	case result = <-errorsCh:
	}
	for _, ln := range listeners {
		_ = ln.Close()
	}
	accepts.Wait()
	s.mu.Lock()
	for conn := range s.connections {
		_ = conn.Close()
	}
	s.mu.Unlock()
	clients.Wait()
	if errors.Is(result, net.ErrClosed) {
		return nil
	}
	return result
}

func (s *Server) flags(e *exported) uint16 {
	f := FlagHasFlags | FlagFlush | FlagMultiConn
	if e.Device.ReadOnly() {
		return f | FlagReadOnly
	}
	return f | FlagFUA | FlagTrim | FlagWriteZeroes
}

func (s *Server) negotiate(conn net.Conn) (*exported, error) {
	var hello [18]byte
	wire.PutUint64(hello[:], magic)
	wire.PutUint64(hello[8:], optionMagic)
	wire.PutUint16(hello[16:], 3)
	if err := writeAll(conn, hello[:]); err != nil {
		return nil, err
	}
	var cf [4]byte
	if _, err := io.ReadFull(conn, cf[:]); err != nil {
		return nil, err
	}
	flags := wire.Uint32(cf[:])
	if flags&1 == 0 || flags & ^uint32(3) != 0 {
		return nil, errors.New("unsupported NBD client flags")
	}
	for i := 0; i < 64; i++ {
		var h [16]byte
		if _, err := io.ReadFull(conn, h[:]); err != nil {
			return nil, err
		}
		if wire.Uint64(h[:]) != optionMagic {
			return nil, errors.New("invalid NBD option magic")
		}
		option, n := wire.Uint32(h[8:]), wire.Uint32(h[12:])
		if n > 64<<10 {
			return nil, errors.New("NBD option exceeds 64 KiB")
		}
		p := make([]byte, int(n))
		if _, err := io.ReadFull(conn, p); err != nil {
			return nil, err
		}
		switch option {
		case optAbort:
			_ = optionReply(conn, option, repAck, nil)
			return nil, io.EOF
		case optList:
			if len(p) != 0 {
				if err := optionReply(conn, option, repInvalid, nil); err != nil {
					return nil, err
				}
				continue
			}
			for _, name := range s.order {
				d := make([]byte, 4+len(name))
				wire.PutUint32(d, uint32(len(name)))
				copy(d[4:], name)
				if err := optionReply(conn, option, repServer, d); err != nil {
					return nil, err
				}
			}
			if err := optionReply(conn, option, repAck, nil); err != nil {
				return nil, err
			}
		case optExportName:
			e := s.exports[string(p)]
			if e == nil {
				return nil, errors.New("unknown NBD export")
			}
			var reply [134]byte
			wire.PutUint64(reply[:], uint64(e.Device.Size()))
			wire.PutUint16(reply[8:], s.flags(e))
			n := 134
			if flags&2 != 0 {
				n = 10
			}
			return e, writeAll(conn, reply[:n])
		case optGo, optInfo:
			if len(p) < 6 {
				if err := optionReply(conn, option, repInvalid, nil); err != nil {
					return nil, err
				}
				continue
			}
			nameLen := int(wire.Uint32(p))
			valid := nameLen <= 4096 && nameLen <= len(p)-6
			if valid {
				valid = len(p) == 6+nameLen+2*int(wire.Uint16(p[4+nameLen:]))
			}
			if !valid {
				if err := optionReply(conn, option, repInvalid, nil); err != nil {
					return nil, err
				}
				continue
			}
			e := s.exports[string(p[4:4+nameLen])]
			if e == nil {
				if err := optionReply(conn, option, repUnknown, nil); err != nil {
					return nil, err
				}
				continue
			}
			d := make([]byte, 12)
			wire.PutUint16(d, infoExport)
			wire.PutUint64(d[2:], uint64(e.Device.Size()))
			wire.PutUint16(d[10:], s.flags(e))
			if err := optionReply(conn, option, repInfo, d); err != nil {
				return nil, err
			}
			// Minimum 1 permits byte-oriented userspace clients. Linux attaches
			// negotiate and expose a 512-byte logical sector.
			b := make([]byte, 14)
			wire.PutUint16(b, infoBlockSize)
			wire.PutUint32(b[2:], 1)
			preferred := uint32(4096)
			if preferred > s.config.MaxRequest {
				preferred = s.config.MaxRequest
			}
			wire.PutUint32(b[6:], preferred)
			wire.PutUint32(b[10:], s.config.MaxRequest)
			if err := optionReply(conn, option, repInfo, b); err != nil {
				return nil, err
			}
			if err := optionReply(conn, option, repAck, nil); err != nil {
				return nil, err
			}
			if option == optGo {
				return e, nil
			}
		default:
			if err := optionReply(conn, option, repUnsupported, nil); err != nil {
				return nil, err
			}
		}
	}
	return nil, errors.New("too many NBD options")
}

func (s *Server) getBuffer(n uint32) []byte {
	if n == 0 {
		return nil
	}
	i := bits.Len32(n - 1)
	if i < 9 {
		i = 9
	}
	if p := s.buffers[i].Get(); p != nil {
		return p.([]byte)[:n]
	}
	return make([]byte, int(n), 1<<i)
}
func (s *Server) putBuffer(p []byte) {
	if cap(p) > 0 {
		s.buffers[bits.Len(uint(cap(p)))-1].Put(p[:cap(p)])
	}
}

func (s *Server) transmit(ctx context.Context, conn net.Conn, e *exported) {
	var pending sync.WaitGroup
	var output sync.Mutex
	defer func() { _ = conn.Close(); pending.Wait() }()
	for {
		var h [28]byte
		if _, err := io.ReadFull(conn, h[:]); err != nil {
			return
		}
		if wire.Uint32(h[:]) != requestMagic {
			return
		}
		flags, cmd := wire.Uint16(h[4:]), wire.Uint16(h[6:])
		handle, off, n := wire.Uint64(h[8:]), wire.Uint64(h[16:]), wire.Uint32(h[24:])
		if cmd == cmdDisconnect {
			return
		}
		if (cmd == cmdRead || cmd == cmdWrite) && n > s.config.MaxRequest {
			return
		}
		select {
		case s.slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		var data []byte
		if cmd == cmdRead || cmd == cmdWrite {
			data = s.getBuffer(n)
		}
		if cmd == cmdWrite {
			if _, err := io.ReadFull(conn, data); err != nil {
				s.putBuffer(data)
				<-s.slots
				return
			}
		}
		exclusive := cmd == cmdFlush || flags&flagFUA != 0
		if exclusive {
			e.barrier.Lock()
		} else {
			e.barrier.RLock()
		}
		pending.Add(1)
		go func() {
			defer pending.Done()
			defer func() {
				if exclusive {
					e.barrier.Unlock()
				} else {
					e.barrier.RUnlock()
				}
				s.putBuffer(data)
				<-s.slots
			}()
			s.requests.Add(1)
			err := s.execute(ctx, e, cmd, flags, off, n, data)
			code := uint32(0)
			if err != nil {
				s.errors.Add(1)
				code = errorCode(err)
			}
			var reply [16]byte
			wire.PutUint32(reply[:], replyMagic)
			wire.PutUint32(reply[4:], code)
			wire.PutUint64(reply[8:], handle)
			output.Lock()
			parts := net.Buffers{reply[:]}
			if cmd == cmdRead && err == nil {
				parts = append(parts, data)
			}
			_, writeErr := parts.WriteTo(conn)
			output.Unlock()
			if writeErr != nil {
				_ = conn.Close()
			}
		}()
	}
}

func (s *Server) execute(ctx context.Context, e *exported, cmd, flags uint16, off uint64, n uint32, data []byte) error {
	allowed := uint16(0)
	if cmd == cmdWrite || cmd == cmdTrim {
		allowed = flagFUA
	}
	if cmd == cmdZero {
		allowed = flagFUA | flagNoHole
	}
	if flags & ^allowed != 0 {
		return syscall.EINVAL
	}
	if cmd == cmdFlush {
		if off != 0 || n != 0 {
			return syscall.EINVAL
		}
		s.flushes.Add(1)
		return e.Device.Flush(ctx)
	}
	if cmd != cmdRead && cmd != cmdWrite && cmd != cmdTrim && cmd != cmdZero {
		return syscall.EINVAL
	}
	if off > uint64(e.Device.Size()) || uint64(n) > uint64(e.Device.Size())-off {
		if cmd == cmdWrite || cmd == cmdZero {
			return syscall.ENOSPC
		}
		return syscall.EINVAL
	}
	if cmd != cmdRead && e.Device.ReadOnly() {
		return syscall.EROFS
	}
	var err error
	switch cmd {
	case cmdRead:
		var got int
		got, err = e.Device.ReadAt(ctx, data, int64(off))
		if err == nil && got != len(data) {
			err = io.ErrUnexpectedEOF
		}
		if err == nil {
			s.readBytes.Add(int64(got))
		}
	case cmdWrite:
		var got int
		got, err = e.Device.WriteAt(ctx, data, int64(off))
		if err == nil && got != len(data) {
			err = io.ErrShortWrite
		}
		if err == nil {
			s.writeBytes.Add(int64(got))
		}
	case cmdTrim:
		s.trims.Add(1)
		err = e.Device.Trim(ctx, int64(off), int64(n))
	case cmdZero:
		err = e.Device.Zero(ctx, int64(off), int64(n), flags&flagNoHole != 0)
	}
	if err == nil && flags&flagFUA != 0 {
		err = e.Device.Flush(ctx)
	}
	return err
}

func errorCode(err error) uint32 {
	if errors.Is(err, syscall.EROFS) {
		return uint32(syscall.EPERM)
	}
	if errors.Is(err, syscall.EDQUOT) || errors.Is(err, syscall.EFBIG) {
		return uint32(syscall.ENOSPC)
	}
	for _, code := range []syscall.Errno{syscall.EINVAL, syscall.ENOSPC, syscall.EPERM, syscall.EIO, syscall.ENOMEM} {
		if errors.Is(err, code) {
			return uint32(code)
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return uint32(syscall.EIO)
	}
	return uint32(syscall.EIO)
}

func (s *Server) String() string {
	return fmt.Sprintf("NBD exports=%d max_request=%d concurrency=%d", len(s.exports), s.config.MaxRequest, s.config.Concurrency)
}

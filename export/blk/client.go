package blk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"sync"
	"syscall"
	"time"
)

// Client is a serial userspace NBD connection. Use several clients for parallel
// I/O, or Attach to let the Linux block layer multiplex requests itself.
type Client struct {
	conn     net.Conn
	mu       sync.Mutex
	info     ExportInfo
	sequence uint64
	closed   bool
}

func beginHandshake(ctx context.Context, network, address string) (net.Conn, func(), error) {
	conn, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, address)
	if err != nil {
		return nil, nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	stop := interruptOnCancel(ctx, conn)
	cleanup := func() { stop(); _ = conn.SetDeadline(time.Time{}) }
	var hello [18]byte
	if _, err = io.ReadFull(conn, hello[:]); err == nil {
		if wire.Uint64(hello[:]) != magic || wire.Uint64(hello[8:]) != optionMagic || wire.Uint16(hello[16:])&1 == 0 {
			err = errors.New("server does not support fixed-newstyle NBD")
		}
	}
	if err == nil {
		flags := uint32(1)
		if wire.Uint16(hello[16:])&2 != 0 {
			flags |= 2
		}
		var cf [4]byte
		wire.PutUint32(cf[:], flags)
		err = writeAll(conn, cf[:])
	}
	if err != nil {
		cleanup()
		_ = conn.Close()
		return nil, nil, err
	}
	return conn, cleanup, nil
}

func interruptOnCancel(ctx context.Context, conn net.Conn) func() {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()); close(done) })
	return func() {
		if !stop() {
			<-done
		}
	}
}

func sendOption(conn net.Conn, option uint32, data []byte) error {
	var h [16]byte
	wire.PutUint64(h[:], optionMagic)
	wire.PutUint32(h[8:], option)
	wire.PutUint32(h[12:], uint32(len(data)))
	if err := writeAll(conn, h[:]); err != nil {
		return err
	}
	return writeAll(conn, data)
}

func Dial(ctx context.Context, network, address, name string) (*Client, error) {
	conn, cleanup, err := beginHandshake(ctx, network, address)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	if len(name) > 4096 {
		_ = conn.Close()
		return nil, errors.New("NBD export name too long")
	}
	p := make([]byte, 8+len(name))
	wire.PutUint32(p, uint32(len(name)))
	copy(p[4:], name)
	wire.PutUint16(p[4+len(name):], 1)
	wire.PutUint16(p[6+len(name):], infoBlockSize)
	if err := sendOption(conn, optGo, p); err != nil {
		_ = conn.Close()
		return nil, err
	}
	info := ExportInfo{Name: name, MinimumBlock: 1, PreferredBlock: 512, MaximumBlock: 32 << 20}
	seen := false
	for i := 0; i < 64; i++ {
		kind, p, err := readOptionReply(conn, optGo)
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		if kind&0x80000000 != 0 {
			_ = conn.Close()
			return nil, fmt.Errorf("NBD export %q rejected: option error %#x", name, kind)
		}
		if kind == repAck {
			if !seen || info.Size <= 0 || info.Size%512 != 0 || info.MinimumBlock == 0 || info.PreferredBlock < info.MinimumBlock || info.MaximumBlock < info.PreferredBlock {
				_ = conn.Close()
				return nil, errors.New("invalid NBD export geometry")
			}
			return &Client{conn: conn, info: info}, nil
		}
		if kind != repInfo || len(p) < 2 {
			continue
		}
		switch wire.Uint16(p) {
		case infoExport:
			if len(p) != 12 || wire.Uint64(p[2:]) > math.MaxInt64 {
				_ = conn.Close()
				return nil, errors.New("invalid NBD export size")
			}
			info.Size = int64(wire.Uint64(p[2:]))
			info.Flags = wire.Uint16(p[10:])
			seen = true
		case infoBlockSize:
			if len(p) != 14 {
				_ = conn.Close()
				return nil, errors.New("invalid NBD block geometry")
			}
			info.MinimumBlock = wire.Uint32(p[2:])
			info.PreferredBlock = wire.Uint32(p[6:])
			info.MaximumBlock = wire.Uint32(p[10:])
		}
	}
	_ = conn.Close()
	return nil, errors.New("too many NBD negotiation replies")
}

func List(ctx context.Context, network, address string) ([]string, error) {
	conn, cleanup, err := beginHandshake(ctx, network, address)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	defer cleanup()
	if err := sendOption(conn, optList, nil); err != nil {
		return nil, err
	}
	var names []string
	for i := 0; i < 4096; i++ {
		kind, p, err := readOptionReply(conn, optList)
		if err != nil {
			return nil, err
		}
		if kind == repAck {
			_ = sendOption(conn, optAbort, nil)
			return names, nil
		}
		if kind != repServer || len(p) < 4 || wire.Uint32(p) > uint32(len(p)-4) {
			return nil, errors.New("invalid NBD export list")
		}
		names = append(names, string(p[4:4+wire.Uint32(p)]))
	}
	return nil, errors.New("too many NBD exports")
}

func (c *Client) Info() ExportInfo { return c.info }

func (c *Client) request(ctx context.Context, cmd, flags uint16, off int64, length uint32, data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return net.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if off < 0 {
		return syscall.EINVAL
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = c.conn.SetDeadline(deadline)
	}
	stop := interruptOnCancel(ctx, c.conn)
	defer func() { stop(); _ = c.conn.SetDeadline(time.Time{}) }()
	c.sequence++
	var h [28]byte
	wire.PutUint32(h[:], requestMagic)
	wire.PutUint16(h[4:], flags)
	wire.PutUint16(h[6:], cmd)
	wire.PutUint64(h[8:], c.sequence)
	wire.PutUint64(h[16:], uint64(off))
	wire.PutUint32(h[24:], length)
	if err := writeAll(c.conn, h[:]); err != nil {
		return c.fail(err)
	}
	if cmd == cmdWrite {
		if err := writeAll(c.conn, data); err != nil {
			return c.fail(err)
		}
	}
	var reply [16]byte
	if _, err := io.ReadFull(c.conn, reply[:]); err != nil {
		return c.fail(err)
	}
	if wire.Uint32(reply[:]) != replyMagic || wire.Uint64(reply[8:]) != c.sequence {
		return c.fail(errors.New("invalid NBD reply"))
	}
	if code := wire.Uint32(reply[4:]); code != 0 {
		return syscall.Errno(code)
	}
	if cmd == cmdRead {
		if _, err := io.ReadFull(c.conn, data); err != nil {
			return c.fail(err)
		}
	}
	return nil
}

func (c *Client) fail(err error) error { c.closed = true; _ = c.conn.Close(); return err }

func (c *Client) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	if uint64(len(p)) > uint64(c.info.MaximumBlock) {
		return 0, errors.New("NBD read exceeds maximum request")
	}
	if err := c.request(ctx, cmdRead, 0, off, uint32(len(p)), p); err != nil {
		return 0, err
	}
	return len(p), nil
}
func (c *Client) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	return c.WriteAtFUA(ctx, p, off, false)
}
func (c *Client) WriteAtFUA(ctx context.Context, p []byte, off int64, fua bool) (int, error) {
	if uint64(len(p)) > uint64(c.info.MaximumBlock) {
		return 0, errors.New("NBD write exceeds maximum request")
	}
	flags := uint16(0)
	if fua {
		flags = flagFUA
	}
	if err := c.request(ctx, cmdWrite, flags, off, uint32(len(p)), p); err != nil {
		return 0, err
	}
	return len(p), nil
}
func (c *Client) Flush(ctx context.Context) error { return c.request(ctx, cmdFlush, 0, 0, 0, nil) }
func (c *Client) Trim(ctx context.Context, off int64, length uint32) error {
	return c.request(ctx, cmdTrim, 0, off, length, nil)
}
func (c *Client) Zero(ctx context.Context, off int64, length uint32, noHole, fua bool) error {
	f := uint16(0)
	if noHole {
		f |= flagNoHole
	}
	if fua {
		f |= flagFUA
	}
	return c.request(ctx, cmdZero, f, off, length, nil)
}

// Close disconnects without an implicit FLUSH; call Flush for durability.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	_ = c.conn.SetWriteDeadline(time.Now().Add(time.Second))
	var h [28]byte
	wire.PutUint32(h[:], requestMagic)
	wire.PutUint16(h[6:], cmdDisconnect)
	_ = writeAll(c.conn, h[:])
	return c.conn.Close()
}

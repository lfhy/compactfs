// Package blk exports persistent sparse volumes through pure-Go NBD over Unix
// sockets or TCP. Other storage implementations can implement Device directly.
package blk

import (
	"encoding/binary"
	"fmt"
	"io"
)

const (
	magic            = uint64(0x4e42444d41474943)
	optionMagic      = uint64(0x49484156454f5054)
	replyOptionMagic = uint64(0x3e889045565a9)
	requestMagic     = uint32(0x25609513)
	replyMagic       = uint32(0x67446698)
	optExportName    = uint32(1)
	optAbort         = uint32(2)
	optList          = uint32(3)
	optInfo          = uint32(6)
	optGo            = uint32(7)
	repAck           = uint32(1)
	repServer        = uint32(2)
	repInfo          = uint32(3)
	repUnsupported   = uint32(0x80000001)
	repInvalid       = uint32(0x80000003)
	repUnknown       = uint32(0x80000006)
	infoExport       = uint16(0)
	infoBlockSize    = uint16(3)
	cmdRead          = uint16(0)
	cmdWrite         = uint16(1)
	cmdDisconnect    = uint16(2)
	cmdFlush         = uint16(3)
	cmdTrim          = uint16(4)
	cmdZero          = uint16(6)
	flagFUA          = uint16(1)
	flagNoHole       = uint16(2)
	FlagHasFlags     = uint16(1)
	FlagReadOnly     = uint16(2)
	FlagFlush        = uint16(4)
	FlagFUA          = uint16(8)
	FlagTrim         = uint16(32)
	FlagWriteZeroes  = uint16(64)
	FlagMultiConn    = uint16(256)
)

var wire = binary.BigEndian

// ExportInfo is the geometry and capability information negotiated with NBD.
type ExportInfo struct {
	Name           string `json:"name"`
	Size           int64  `json:"size"`
	Flags          uint16 `json:"flags"`
	MinimumBlock   uint32 `json:"minimum_block"`
	PreferredBlock uint32 `json:"preferred_block"`
	MaximumBlock   uint32 `json:"maximum_block"`
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func optionReply(w io.Writer, option, kind uint32, data []byte) error {
	var h [20]byte
	wire.PutUint64(h[:], replyOptionMagic)
	wire.PutUint32(h[8:], option)
	wire.PutUint32(h[12:], kind)
	wire.PutUint32(h[16:], uint32(len(data)))
	if err := writeAll(w, h[:]); err != nil {
		return err
	}
	return writeAll(w, data)
}

func readOptionReply(r io.Reader, option uint32) (uint32, []byte, error) {
	var h [20]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return 0, nil, err
	}
	if wire.Uint64(h[:]) != replyOptionMagic || wire.Uint32(h[8:]) != option {
		return 0, nil, fmt.Errorf("invalid NBD option reply")
	}
	n := wire.Uint32(h[16:])
	if n > 64<<10 {
		return 0, nil, fmt.Errorf("NBD option reply exceeds 64 KiB")
	}
	p := make([]byte, int(n))
	_, err := io.ReadFull(r, p)
	return wire.Uint32(h[12:]), p, err
}

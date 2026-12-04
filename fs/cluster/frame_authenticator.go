package cluster

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"strconv"
)

const frameAuthenticatorScratchLimit = 64 << 10
const frameAuthenticatorStreamChunk = 1024

// frameAuthenticator belongs to exactly one connection direction and one loop.
// It must not be shared between the reader and writer, or between connections.
// A loop releases its keyed state and bounded scratch when it exits; there is
// no credential cache or pool. Handshake authentication uses the original path.
type frameAuthenticator struct {
	mac     hash.Hash
	label   string
	scratch []byte
	// stream is used only by this authenticator's owning read/write loop when
	// a metadata string exceeds the bounded scratch budget.
	stream   [frameAuthenticatorStreamChunk]byte
	prefix   [8]byte
	numbers  [3][20]byte
	digest   [sha256.Size]byte
	provided [sha256.Size]byte
}

func newFrameAuthenticator(secret, direction string) *frameAuthenticator {
	return &frameAuthenticator{
		mac:   hmac.New(sha256.New, []byte(secret)),
		label: "cpfs-rpc-v1-" + direction,
	}
}

func (a *frameAuthenticator) sum(f rpcFrame) []byte {
	a.mac.Reset()
	version := strconv.AppendInt(a.numbers[0][:0], int64(f.Version), 10)
	sequence := strconv.AppendUint(a.numbers[1][:0], f.Sequence, 10)
	deadline := strconv.AppendInt(a.numbers[2][:0], f.Deadline, 10)
	var code, message string
	if f.Error != nil {
		code, message = f.Error.Code, f.Error.Message
	}
	// Bound retained memory using the complete encoded input, including token
	// and error strings. A small payload alone does not make a small MAC input.
	size := 15*8 + len(a.label)
	// The payload is one of the 15 length-prefixed fields.  Exclude both its
	// bytes and its length prefix when deciding whether surrounding metadata
	// can use the bounded scratch buffer.
	small := size <= frameAuthenticatorScratchLimit
	lengths := [...]int{
		len(version), len(f.Type), len(f.ClusterID), len(f.NodeID), len(f.ConnID),
		len(f.AccessKeyID), len(f.SecurityToken), len(sequence), len(f.RequestID),
		len(f.Method), len(deadline), len(f.Payload), len(code), len(message),
	}
	for _, length := range lengths {
		if length > frameAuthenticatorScratchLimit-size {
			small = false
			break
		}
		size += length
	}
	if small {
		if cap(a.scratch) < size {
			a.scratch = make([]byte, 0, size)
		}
		input := a.scratch[:0]
		input = appendMACStringField(input, a.label)
		input = appendMACBytesField(input, version)
		input = appendMACStringField(input, f.Type)
		input = appendMACStringField(input, f.ClusterID)
		input = appendMACStringField(input, f.NodeID)
		input = appendMACStringField(input, f.ConnID)
		input = appendMACStringField(input, f.AccessKeyID)
		input = appendMACStringField(input, f.SecurityToken)
		input = appendMACBytesField(input, sequence)
		input = appendMACStringField(input, f.RequestID)
		input = appendMACStringField(input, f.Method)
		input = appendMACBytesField(input, deadline)
		input = appendMACBytesField(input, f.Payload)
		input = appendMACStringField(input, code)
		input = appendMACStringField(input, message)
		_, _ = a.mac.Write(input)
	} else {
		// Large payloads must remain out of the retained scratch buffer, but the
		// surrounding fields are normally tiny. Assemble those fields in one
		// bounded prefix/suffix so string-to-byte conversions do not allocate for
		// every metadata field on every large RPC frame.
		metadataSize := 14*8 + len(a.label)
		for index, length := range lengths {
			if index == 11 { // payload bytes and its length prefix are excluded.
				continue
			}
			if metadataSize > frameAuthenticatorScratchLimit || length > frameAuthenticatorScratchLimit-metadataSize {
				metadataSize = frameAuthenticatorScratchLimit + 1
				break
			}
			metadataSize += length
		}
		if metadataSize <= frameAuthenticatorScratchLimit {
			if cap(a.scratch) < metadataSize {
				a.scratch = make([]byte, 0, metadataSize)
			}
			input := a.scratch[:0]
			input = appendMACStringField(input, a.label)
			input = appendMACBytesField(input, version)
			input = appendMACStringField(input, f.Type)
			input = appendMACStringField(input, f.ClusterID)
			input = appendMACStringField(input, f.NodeID)
			input = appendMACStringField(input, f.ConnID)
			input = appendMACStringField(input, f.AccessKeyID)
			input = appendMACStringField(input, f.SecurityToken)
			input = appendMACBytesField(input, sequence)
			input = appendMACStringField(input, f.RequestID)
			input = appendMACStringField(input, f.Method)
			input = appendMACBytesField(input, deadline)
			input = appendMACFieldLength(input, len(f.Payload))
			_, _ = a.mac.Write(input)
			_, _ = a.mac.Write(f.Payload)
			input = input[:0]
			input = appendMACStringField(input, code)
			input = appendMACStringField(input, message)
			_, _ = a.mac.Write(input)
		} else {
			// Preserve the original streaming order without retaining a large frame.
			a.writeString(a.label)
			a.writeBytes(version)
			a.writeString(f.Type)
			a.writeString(f.ClusterID)
			a.writeString(f.NodeID)
			a.writeString(f.ConnID)
			a.writeString(f.AccessKeyID)
			a.writeString(f.SecurityToken)
			a.writeBytes(sequence)
			a.writeString(f.RequestID)
			a.writeString(f.Method)
			a.writeBytes(deadline)
			a.writeBytes(f.Payload)
			a.writeString(code)
			a.writeString(message)
		}
	}
	return a.mac.Sum(a.digest[:0])
}

func (a *frameAuthenticator) writeBytes(field []byte) {
	binary.BigEndian.PutUint64(a.prefix[:], uint64(len(field)))
	_, _ = a.mac.Write(a.prefix[:])
	_, _ = a.mac.Write(field)
}

func appendMACFieldLength(dst []byte, size int) []byte {
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(size))
	return append(dst, length[:]...)
}

func (a *frameAuthenticator) writeString(field string) {
	binary.BigEndian.PutUint64(a.prefix[:], uint64(len(field)))
	_, _ = a.mac.Write(a.prefix[:])
	for len(field) != 0 {
		n := copy(a.stream[:], field)
		_, _ = a.mac.Write(a.stream[:n])
		field = field[n:]
	}
}

func (a *frameAuthenticator) sign(f *rpcFrame) {
	var encoded [sha256.Size * 2]byte
	hex.Encode(encoded[:], a.sum(*f))
	// The frame owns its signature; no reusable digest or scratch escapes.
	f.Signature = string(encoded[:])
}

func (a *frameAuthenticator) valid(f rpcFrame) bool {
	if len(f.Signature) != hex.EncodedLen(sha256.Size) {
		return false
	}
	if _, err := hex.Decode(a.provided[:], []byte(f.Signature)); err != nil {
		return false
	}
	return hmac.Equal(a.provided[:], a.sum(f))
}

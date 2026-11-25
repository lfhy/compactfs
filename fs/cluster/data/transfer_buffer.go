package data

import "sync"

const transferBufferSize = 64 << 10

// The pool only recycles bounded scratch space used by io.CopyBuffer. Its
// backing array may contain the last copied bytes, but it carries no object
// reference or request state across transfers and is never used as a result
// buffer, so it cannot affect publication, fencing, or confirmation semantics.
var transferBufferPool = sync.Pool{
	New: func() any { return make([]byte, transferBufferSize) },
}

func acquireTransferBuffer() []byte {
	return transferBufferPool.Get().([]byte)
}

func releaseTransferBuffer(buf []byte) {
	if cap(buf) != transferBufferSize {
		return
	}
	transferBufferPool.Put(buf[:transferBufferSize])
}

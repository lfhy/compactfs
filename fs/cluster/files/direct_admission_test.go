package files

import (
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

// Admission ownership failures must keep their stale semantics all the way
// through the direct RPC response. Mapping them to EIO makes a fenced writer
// indistinguishable from a backend failure.
func TestDirectLeaseAdmissionKeepsStaleErrno(t *testing.T) {
	s := &Server{}
	reply := failure(s.leaseError(fmt.Errorf("metadata admission: %w", writerlease.ErrStale)))
	if !errors.Is(reply.err(), syscall.ESTALE) {
		t.Fatalf("fenced direct commit errno=%d error=%v", reply.Errno, reply.err())
	}
	if reply.Message == "" || !strings.Contains(reply.Message, writerlease.ErrStale.Error()) {
		t.Fatalf("fenced direct commit lost its cause: %+v", reply)
	}
}

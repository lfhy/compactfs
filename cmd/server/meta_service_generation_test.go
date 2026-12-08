package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

type testMetaGenerationAuthority struct {
	status      cm.Status
	views       int
	statusReads int
	onView      func()
	fence       cm.DeletionFence
	fenced      bool
}

func (a *testMetaGenerationAuthority) Status() cm.Status {
	a.statusReads++
	return a.status
}

func (a *testMetaGenerationAuthority) ViewBarrier(ctx context.Context, fn func(cm.Status) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.views++
	if a.onView != nil {
		a.onView()
	}
	return fn(a.status)
}

func (a *testMetaGenerationAuthority) DeletionFenceState() (cm.DeletionFence, bool) {
	return a.fence, a.fenced
}

func testMetaServingStatus() cm.Status {
	return cm.Status{ClusterID: "generation", NodeID: "meta", Incarnation: "epoch", Epoch: 3, Role: cm.Leader, Ready: true, Active: true, Term: 8, Activation: 2}
}

func TestMetaServiceGenerationBindsGateAndNativeAdmission(t *testing.T) {
	a := &testMetaGenerationAuthority{status: testMetaServingStatus()}
	generation := metaServiceGeneration{authority: a, expected: a.status}
	if err := generation.Gate(t.Context()); err != nil || a.views != 1 || a.statusReads != 0 {
		t.Fatalf("fresh generation view: err=%v views=%d status_reads=%d", err, a.views, a.statusReads)
	}
	if err := generation.Admit(t.Context()); err != nil || a.views != 1 || a.statusReads != 1 {
		t.Fatalf("native callback must use pure status: err=%v views=%d status_reads=%d", err, a.views, a.statusReads)
	}
	for _, changed := range []string{"term", "activation", "inactive"} {
		t.Run(changed, func(t *testing.T) {
			a.status = generation.expected
			switch changed {
			case "term":
				a.status.Term++
			case "activation":
				a.status.Activation++
			case "inactive":
				a.status.Active = false
			}
			for _, check := range []func(context.Context) error{generation.Gate, generation.Admit} {
				if err := check(t.Context()); !errors.Is(err, syscall.ESTALE) || !errors.Is(err, cm.ErrNotReady) || errors.Is(err, cm.ErrNotLeader) {
					t.Fatalf("generation refusal must preserve stale/not-ready cause: %v", err)
				}
			}
		})
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := generation.Admit(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled native admission: %v", err)
	}
}

func TestMetaServiceGenerationRejectsActiveDeletionFence(t *testing.T) {
	a := &testMetaGenerationAuthority{status: testMetaServingStatus()}
	generation := metaServiceGeneration{authority: a, expected: a.status}
	if err := generation.Admit(t.Context()); err != nil {
		t.Fatalf("unfenced admission: %v", err)
	}
	a.fence = cm.DeletionFence{Epoch: 2, ID: "0123456789abcdef0123456789abcdef"}
	a.fenced = true
	err := generation.Admit(t.Context())
	if !errors.Is(err, syscall.EBUSY) || !errors.Is(err, cm.ErrDeletionFenceActive) {
		t.Fatalf("fenced admission must be a definite EBUSY: %v", err)
	}
	// The sweep admission is the only path allowed through an active fence.
	// It still refuses a stale generation so an old leader cannot prune.
	if err := generation.AdmitSweep(t.Context()); err != nil {
		t.Fatalf("sweep admission lost the active generation: %v", err)
	}
	stale := a.status
	stale.Activation++
	staleGeneration := metaServiceGeneration{authority: &testMetaGenerationAuthority{status: stale}, expected: a.status}
	if err := staleGeneration.AdmitSweep(t.Context()); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("sweep admission accepted a stale generation: %v", err)
	}
	// Health/quorum Gate is not a publication: an active fence must not turn
	// the leader unhealthy, it must only refuse commits.
	if err := generation.Gate(t.Context()); err != nil {
		t.Fatalf("fence changed quorum health gate: %v", err)
	}
	a.fenced = false
	if err := generation.Admit(t.Context()); err != nil {
		t.Fatalf("admission after clearing the fence: %v", err)
	}
}

func TestMetaFilesHealthRejectsPublishedOldGenerationAndReplacement(t *testing.T) {
	a := &testMetaGenerationAuthority{status: testMetaServingStatus()}
	old := metaServiceGeneration{authority: a, expected: a.status}
	published := &metaPublishedFiles{files: &clusterfs.Server{}, gate: old.Gate}
	var active atomic.Pointer[metaPublishedFiles]
	active.Store(published)
	readyCalls := 0
	health := metaFilesHealth(&active, func() error { readyCalls++; return nil })
	status := func() int {
		r := httptest.NewRecorder()
		health(r, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		return r.Code
	}
	if got := status(); got != http.StatusOK {
		t.Fatalf("initial published generation health=%d", got)
	}
	// Authority has reactivated while the exact old Files pointer is still
	// published. A generic fresh Check would succeed here; its bound Gate must not.
	a.status.Term++
	a.status.Activation++
	if got := status(); got != http.StatusServiceUnavailable || readyCalls != 1 || active.Load() != published {
		t.Fatalf("old published Files accepted new activation: health=%d ready_calls=%d", got, readyCalls)
	}
	current := metaServiceGeneration{authority: a, expected: a.status}
	replacement := &metaPublishedFiles{files: &clusterfs.Server{}, gate: current.Gate}
	active.Store(replacement)
	if got := status(); got != http.StatusOK {
		t.Fatalf("replacement published generation health=%d", got)
	}
	a.onView = func() { active.Store(nil) }
	if got := status(); got != http.StatusServiceUnavailable {
		t.Fatalf("retired during quorum admission health=%d", got)
	}
	a.onView = nil
	active.Store(replacement)
	health = metaFilesHealth(&active, func() error {
		active.Store(&metaPublishedFiles{files: &clusterfs.Server{}, gate: current.Gate})
		return nil
	})
	if got := status(); got != http.StatusServiceUnavailable {
		t.Fatalf("replaced during placement readiness health=%d", got)
	}
}

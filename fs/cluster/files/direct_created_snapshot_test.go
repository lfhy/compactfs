package files

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type createdSnapshotStub struct {
	entry     meta.Entry
	version   string
	ready     bool
	err       error
	created   int
	versioned int
	ordinary  int
	scalar    int
}

func (s *createdSnapshotStub) ExternalSnapshotForDirectCreatedWithVersion(context.Context) (meta.Entry, string, bool, error) {
	s.created++
	return s.entry, s.version, s.ready, s.err
}

func (s *createdSnapshotStub) ExternalSnapshotForDirectWithVersion(context.Context) (meta.Entry, string, error) {
	s.versioned++
	return s.entry, s.version, nil
}

func (s *createdSnapshotStub) ExternalSnapshotForDirect(context.Context) (meta.Entry, error) {
	s.ordinary++
	return s.entry, nil
}

func (s *createdSnapshotStub) ExternalSnapshot(context.Context) (meta.Entry, error) {
	s.scalar++
	return s.entry, nil
}

func (*createdSnapshotStub) CommitExternalBeforeAdmitted(context.Context, string, int64, []core.ExternalChunk, time.Time, meta.CommitAdmission) (meta.Entry, error) {
	panic("unexpected scalar commit")
}

func (*createdSnapshotStub) CommitExternalWindowAdmitted(context.Context, int64, chunk.Ref, core.ExternalChunk, time.Time, meta.CommitAdmission) (meta.Entry, error) {
	panic("unexpected scalar window commit")
}

func (*createdSnapshotStub) CommitExternalDirectBeforeAdmitted(context.Context, string, int64, []core.ExternalChunk, time.Time, meta.CommitAdmission) (meta.Entry, error) {
	panic("unexpected direct commit")
}

func (*createdSnapshotStub) CommitExternalWindowDirectAdmitted(context.Context, string, int64, chunk.Ref, core.ExternalChunk, time.Time, meta.CommitAdmission) (meta.Entry, error) {
	panic("unexpected direct window commit")
}

func TestDirectExternalSnapshotUsesCreatedProofWithoutFallback(t *testing.T) {
	stub := &createdSnapshotStub{
		entry:   meta.Entry{Inode: 91, Size: 7},
		version: "created-version",
		ready:   true,
	}
	entry, version, err := directExternalSnapshot(t.Context(), stub)
	if err != nil || entry.Inode != 91 || version != "created-version" {
		t.Fatalf("created snapshot entry=%+v version=%q err=%v", entry, version, err)
	}
	if stub.created != 1 || stub.versioned != 0 || stub.ordinary != 0 || stub.scalar != 0 {
		t.Fatalf("created snapshot calls created=%d versioned=%d direct=%d scalar=%d", stub.created, stub.versioned, stub.ordinary, stub.scalar)
	}
}

func TestDirectExternalSnapshotFallsBackWhenCreatedProofUnavailable(t *testing.T) {
	stub := &createdSnapshotStub{
		entry:   meta.Entry{Inode: 92, Size: 8},
		version: "ordinary-version",
		ready:   false,
	}
	entry, version, err := directExternalSnapshot(t.Context(), stub)
	if err != nil || entry.Inode != 92 || version != "ordinary-version" {
		t.Fatalf("fallback snapshot entry=%+v version=%q err=%v", entry, version, err)
	}
	if stub.created != 1 || stub.versioned != 1 || stub.ordinary != 0 || stub.scalar != 0 {
		t.Fatalf("fallback snapshot calls created=%d versioned=%d direct=%d scalar=%d", stub.created, stub.versioned, stub.ordinary, stub.scalar)
	}
}

func TestDirectExternalSnapshotCreatedErrorNeverRetries(t *testing.T) {
	injected := errors.New("created snapshot failed")
	stub := &createdSnapshotStub{
		entry:   meta.Entry{Inode: 93, Size: 9},
		version: "failed-version",
		ready:   false,
		err:     injected,
	}
	if _, _, err := directExternalSnapshot(t.Context(), stub); !errors.Is(err, injected) {
		t.Fatalf("created snapshot error=%v, want %v", err, injected)
	}
	if stub.created != 1 || stub.versioned != 0 || stub.ordinary != 0 || stub.scalar != 0 {
		t.Fatalf("failed created snapshot calls created=%d versioned=%d direct=%d scalar=%d", stub.created, stub.versioned, stub.ordinary, stub.scalar)
	}
}

type snapshotBranchProbe struct {
	core.DataFile
	externalFile
	created   createdDirectSnapshotFile
	versioned versionedDirectExternalFile
	createdN  int
	versionN  int
}

func (p *snapshotBranchProbe) ExternalSnapshotForDirectCreatedWithVersion(ctx context.Context) (meta.Entry, string, bool, error) {
	p.createdN++
	return p.created.ExternalSnapshotForDirectCreatedWithVersion(ctx)
}

func (p *snapshotBranchProbe) ExternalSnapshotForDirectWithVersion(ctx context.Context) (meta.Entry, string, error) {
	p.versionN++
	return p.versioned.ExternalSnapshotForDirectWithVersion(ctx)
}

func TestWholeFileBeginPrepareConsumesDurableCreateSnapshot(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	body := []byte("durable create feeds first begin/prepare")
	created, err := client.CreateDataWithLease(f.ctx, 1, "created-snapshot-branch", int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	file := created.(*File)
	server := f.files.server
	server.mu.Lock()
	shared := server.files[file.Inode()]
	if shared == nil {
		server.mu.Unlock()
		t.Fatal("created shared file is absent")
	}
	shared.mu.Lock()
	real := shared.file
	probe := &snapshotBranchProbe{
		DataFile:     real.(core.DataFile),
		externalFile: real.(externalFile),
		created:      real.(createdDirectSnapshotFile),
		versioned:    real.(versionedDirectExternalFile),
	}
	shared.file = probe
	shared.mu.Unlock()
	server.mu.Unlock()

	prepared, prepareErr := file.beginPrepare(f.ctx, body)
	server.mu.Lock()
	shared.mu.Lock()
	shared.file = real
	shared.mu.Unlock()
	server.mu.Unlock()
	if prepareErr != nil || prepared.BeginPrepareStatus != beginPreparePrepared || prepared.Direct == nil {
		t.Fatalf("begin prepare status=%q direct=%+v err=%v", prepared.BeginPrepareStatus, prepared.Direct, prepareErr)
	}
	if probe.createdN != 1 || probe.versionN != 0 {
		t.Fatalf("begin prepare snapshot branches created=%d versioned=%d", probe.createdN, probe.versionN)
	}
	file.abortDirect(prepared.Direct.ID)
	if err := file.Close(f.ctx); err != nil {
		t.Fatal(err)
	}
}

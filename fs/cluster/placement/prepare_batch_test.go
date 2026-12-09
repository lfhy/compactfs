package placement

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func primeDescriptor(t *testing.T, s *Store, body []byte) (string, clusterdata.Descriptor) {
	t.Helper()
	d, err := clusterdata.NewScopedDescriptor(s.namespaceID, chunk.Hash(body), int64(len(body)), "raw", body)
	if err != nil {
		t.Fatal(err)
	}
	key, err := chunk.Key(d.RawHash)
	if err != nil {
		t.Fatal(err)
	}
	return key, d
}

func TestPrimePrepareVolumesUsesOneBatchAndLeavesPreparedOwnershipIndependent(t *testing.T) {
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 8, 8)
	commit := installPublicationTestCommit(store)
	requests := make([]PrepareVolumeRequest, 8)
	descriptors := make([]clusterdata.Descriptor, len(requests))
	for i := range requests {
		body := bytes.Repeat([]byte{byte('a' + i)}, 1024+i)
		key, descriptor := primeDescriptor(t, store, body)
		requests[i] = PrepareVolumeRequest{Key: key, Descriptor: descriptor}
		descriptors[i] = descriptor
	}
	if err := store.PrimePrepareVolumes(t.Context(), requests); err != nil {
		t.Fatal(err)
	}
	if got := commit.prepares.Load(); got != 1 {
		t.Fatalf("prime batch committers=%d want 1", got)
	}
	store.reservationMu.Lock()
	reservations := len(store.reservations)
	store.reservationMu.Unlock()
	if reservations != 0 {
		t.Fatalf("prime created %d upload reservations, want 0", reservations)
	}
	commandsAfterPrime := commit.commands.Load()
	if commandsAfterPrime == 0 {
		t.Fatal("prime committed no volume mutations")
	}
	uploads := make(map[string]struct{}, len(requests))
	for i, request := range requests {
		prepared, err := store.Prepare(t.Context(), request.Key, descriptors[i])
		if err != nil {
			t.Fatalf("prepare %d after prime: %v", i, err)
		}
		if prepared.Existing {
			t.Fatalf("prepare %d unexpectedly found existing content", i)
		}
		if _, duplicate := uploads[prepared.UploadID]; duplicate {
			t.Fatalf("prepare %d reused upload identity %q", i, prepared.UploadID)
		}
		uploads[prepared.UploadID] = struct{}{}
		store.ReleasePrepared(prepared)
	}
	if got := commit.commands.Load(); got != commandsAfterPrime {
		t.Fatalf("scalar prepares after a complete prime allocated %d extra commands", got-commandsAfterPrime)
	}
}

func TestPrimePrepareVolumesIsBestEffortAndPreservesScalarConflicts(t *testing.T) {
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 1, 1)
	commit := installPublicationTestCommit(store)
	firstBody := []byte("original canonical content")
	firstKey, firstDescriptor := primeDescriptor(t, store, firstBody)
	first := preparePublication(t, store, top, firstKey, firstBody)
	if _, err := store.Publish(t.Context(), first.Prepared, first.Receipts); err != nil {
		t.Fatal(err)
	}

	secondBody := []byte("different content for the same key")
	_, secondDescriptor := primeDescriptor(t, store, secondBody)
	secondKey := firstKey
	thirdBody := []byte("third independent content")
	thirdKey, thirdDescriptor := primeDescriptor(t, store, thirdBody)
	err := store.PrimePrepareVolumes(t.Context(), []PrepareVolumeRequest{
		{Key: secondKey, Descriptor: secondDescriptor},
		{Key: thirdKey, Descriptor: thirdDescriptor},
	})
	if !errors.Is(err, ErrPrimeUnsupported) {
		t.Fatalf("single-object geometry prime error=%v want ErrPrimeUnsupported", err)
	}
	if commit.prepares.Load() != 0 || commit.commands.Load() != 0 {
		t.Fatal("unsupported prime committed before falling back")
	}
	if _, err := store.Prepare(t.Context(), secondKey, secondDescriptor); !errors.Is(err, clusterdata.ErrConflict) {
		t.Fatalf("conflicting prepare after unsupported prime=%v want conflict", err)
	}
	prepared, err := store.Prepare(t.Context(), thirdKey, thirdDescriptor)
	if err != nil {
		t.Fatalf("independent prepare after unsupported prime: %v", err)
	}
	store.ReleasePrepared(prepared)
	_ = firstDescriptor
}

func TestPrimePrepareVolumesWithoutBatchCommitterIsNoOp(t *testing.T) {
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 8, 1)
	key, descriptor := primeDescriptor(t, store, []byte("no batch committer"))
	if err := store.PrimePrepareVolumes(t.Context(), []PrepareVolumeRequest{{Key: key, Descriptor: descriptor}}); err != nil {
		t.Fatal(err)
	}
	if len(store.volumes) != 0 {
		t.Fatalf("scalar store prime created %d volumes", len(store.volumes))
	}
	prepared, err := store.Prepare(t.Context(), key, descriptor)
	if err != nil {
		t.Fatal(err)
	}
	store.ReleasePrepared(prepared)
}

func TestPrimePrepareVolumesRejectsMalformedGroupsBeforeMutation(t *testing.T) {
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 8, 1)
	commit := installPublicationTestCommit(store)
	key, descriptor := primeDescriptor(t, store, []byte("bounded"))
	if err := store.PrimePrepareVolumes(t.Context(), make([]PrepareVolumeRequest, MaxApplyBatch+1)); !errors.Is(err, ErrPrimeUnsupported) {
		t.Fatalf("oversized prime group error=%v want ErrPrimeUnsupported", err)
	}
	if commit.prepares.Load() != 0 || commit.commands.Load() != 0 {
		t.Fatal("oversized prime reached the committer")
	}
	bad := descriptor
	bad.NamespaceID = "other"
	if err := store.PrimePrepareVolumes(t.Context(), []PrepareVolumeRequest{{Key: key, Descriptor: bad}}); !errors.Is(err, ErrPrimeUnsupported) {
		t.Fatalf("foreign descriptor error=%v want ErrPrimeUnsupported", err)
	}
	if commit.prepares.Load() != 0 || commit.commands.Load() != 0 {
		t.Fatal("invalid prime reached the committer")
	}
}

func TestPrimePrepareVolumesMalformedMemberLeavesSiblingsToScalarPath(t *testing.T) {
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 8, 8)
	commit := installPublicationTestCommit(store)
	firstKey, firstDescriptor := primeDescriptor(t, store, []byte("first sibling"))
	secondKey, secondDescriptor := primeDescriptor(t, store, []byte("second sibling"))
	badKey, badDescriptor := primeDescriptor(t, store, []byte("bad sibling"))
	badDescriptor.NamespaceID = "other"
	err := store.PrimePrepareVolumes(t.Context(), []PrepareVolumeRequest{
		{Key: firstKey, Descriptor: firstDescriptor},
		{Key: badKey, Descriptor: badDescriptor},
		{Key: secondKey, Descriptor: secondDescriptor},
	})
	if !errors.Is(err, ErrPrimeUnsupported) {
		t.Fatalf("mixed malformed prime error=%v want ErrPrimeUnsupported", err)
	}
	if commit.prepares.Load() != 0 || commit.commands.Load() != 0 || len(store.volumes) != 0 {
		t.Fatal("pre-mutation prime refusal changed store state")
	}
	for _, request := range []PrepareVolumeRequest{
		{Key: firstKey, Descriptor: firstDescriptor},
		{Key: secondKey, Descriptor: secondDescriptor},
	} {
		prepared, err := store.Prepare(t.Context(), request.Key, request.Descriptor)
		if err != nil {
			t.Fatalf("healthy sibling prepare: %v", err)
		}
		store.ReleasePrepared(prepared)
	}
	if _, err := store.Prepare(t.Context(), badKey, badDescriptor); err == nil {
		t.Fatal("malformed sibling unexpectedly prepared")
	}
}

func TestPrimePrepareVolumesHonorsPublicationAdmission(t *testing.T) {
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 8, 8)
	commit := installPublicationTestCommit(store)
	requests := make([]PrepareVolumeRequest, 4)
	for i := range requests {
		body := bytes.Repeat([]byte{byte('m' + i)}, 512+i)
		key, descriptor := primeDescriptor(t, store, body)
		requests[i] = PrepareVolumeRequest{Key: key, Descriptor: descriptor}
	}
	fence := errors.New("serving generation retired")
	store.SetAdmission(func(context.Context) error { return fence })
	err := store.PrimePrepareVolumes(t.Context(), requests)
	if !errors.Is(err, fence) {
		t.Fatalf("admission-refused prime error=%v want fence", err)
	}
	if commit.commands.Load() != 0 || len(store.volumes) != 0 {
		t.Fatal("admission-refused prime mutated volumes")
	}
	store.reservationMu.Lock()
	reservations := len(store.reservations)
	store.reservationMu.Unlock()
	if reservations != 0 {
		t.Fatalf("admission-refused prime created %d reservations", reservations)
	}
	store.SetAdmission(nil)
	if err := store.PrimePrepareVolumes(t.Context(), requests); err != nil {
		t.Fatalf("prime after admission restore: %v", err)
	}
	if commit.commands.Load() == 0 {
		t.Fatal("prime after admission restore committed no volume mutations")
	}
}

func TestPrimePrepareVolumesConcurrentWritersPreserveIndependentCapacity(t *testing.T) {
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 8, 8)
	commit := installPublicationTestCommit(store)
	build := func(prefix byte, count int) []PrepareVolumeRequest {
		requests := make([]PrepareVolumeRequest, count)
		for i := range requests {
			body := bytes.Repeat([]byte{prefix}, 768+i)
			key, descriptor := primeDescriptor(t, store, body)
			requests[i] = PrepareVolumeRequest{Key: key, Descriptor: descriptor}
		}
		return requests
	}
	first := build('c', 8)
	second := build('d', 8)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, requests := range [][]PrepareVolumeRequest{first, second} {
		wg.Add(1)
		go func(requests []PrepareVolumeRequest) {
			defer wg.Done()
			errs <- store.PrimePrepareVolumes(t.Context(), requests)
		}(requests)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent prime: %v", err)
		}
	}
	commands := commit.commands.Load()
	if commands < 2 {
		t.Fatalf("concurrent primes committed %d volume mutations, want at least 2", commands)
	}
	for _, requests := range [][]PrepareVolumeRequest{first, second} {
		for _, request := range requests {
			prepared, err := store.Prepare(t.Context(), request.Key, request.Descriptor)
			if err != nil {
				t.Fatalf("prepare after concurrent prime: %v", err)
			}
			store.ReleasePrepared(prepared)
		}
	}
	if got := commit.commands.Load(); got != commands {
		t.Fatalf("scalar prepares after concurrent prime allocated %d extra commands", got-commands)
	}
}

func TestPrimePrepareVolumesCommittedIndeterminatePrefixSurvivesRestart(t *testing.T) {
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 8, 4)
	commit := installPublicationTestCommit(store)
	requests := make([]PrepareVolumeRequest, 4)
	for i := range requests {
		body := bytes.Repeat([]byte(fmt.Sprintf("unknown-%d", i)), 128)
		key, descriptor := primeDescriptor(t, store, body)
		requests[i] = PrepareVolumeRequest{Key: key, Descriptor: descriptor}
	}
	// Simulate a committed native range whose caller loses the ACK: every
	// mutation applies and syncs, then the committer returns indeterminate.
	commit.after = func(ctx context.Context, commands []cm.DomainPayload) error {
		for _, command := range commands {
			if err := store.Apply(ctx, commit.sequence.Add(1), command.Payload); err != nil {
				return err
			}
		}
		return cm.ErrIndeterminate
	}
	if err := store.PrimePrepareVolumes(t.Context(), requests); !errors.Is(err, cm.ErrIndeterminate) {
		t.Fatalf("lost-ACK prime error=%v want indeterminate", err)
	}
	durable := len(store.volumes)
	if durable == 0 {
		t.Fatal("lost-ACK prime left no durable volume prefix")
	}
	path := store.db.Path()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(Config{Path: path, Nodes: top.Members, Client: top.client,
		MaxObjectBytes: 64 << 10, DataVolumeBytes: 64 << 10, DataVolumeObjects: 8, DataVolumeSlots: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	if len(restarted.volumes) != durable {
		t.Fatalf("restart retained %d volumes, want %d", len(restarted.volumes), durable)
	}
	commitAfter := installPublicationTestCommit(restarted)
	for i, request := range requests {
		prepared, err := restarted.Prepare(t.Context(), request.Key, request.Descriptor)
		if err != nil {
			t.Fatalf("restart prepare %d: %v", i, err)
		}
		restarted.ReleasePrepared(prepared)
	}
	if got := commitAfter.commands.Load(); got != 0 {
		t.Fatalf("restart scalar prepares allocated %d extra commands", got)
	}
}

func TestPrimePrepareVolumesCrashPrefixLeavesOnlyDurableVolumes(t *testing.T) {
	top := newTopology(t, 3)
	store := openVolumeStore(t, top, 8, 4)
	commit := installPublicationTestCommit(store)
	requests := make([]PrepareVolumeRequest, 4)
	for i := range requests {
		body := bytes.Repeat([]byte(fmt.Sprintf("prefix-%d", i)), 64)
		key, descriptor := primeDescriptor(t, store, body)
		requests[i] = PrepareVolumeRequest{Key: key, Descriptor: descriptor}
	}
	if err := store.PrimePrepareVolumes(t.Context(), requests); err != nil {
		t.Fatal(err)
	}
	if commit.prepares.Load() != 1 {
		t.Fatalf("prime committers=%d want 1", commit.prepares.Load())
	}
	// The prime is a committed volume prefix, not a claim that any descriptor
	// exists. Restarting the store must retain those volumes and let each exact
	// scalar Prepare proceed without recreating them.
	path := store.db.Path()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(Config{Path: path, Nodes: top.Members, Client: top.client,
		MaxObjectBytes: 64 << 10, DataVolumeBytes: 64 << 10, DataVolumeObjects: 8, DataVolumeSlots: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	if len(restarted.volumes) == 0 {
		t.Fatal("restart lost the primed volume prefix")
	}
	for i, request := range requests {
		prepared, err := restarted.Prepare(t.Context(), request.Key, request.Descriptor)
		if err != nil {
			t.Fatalf("restart prepare %d: %v", i, err)
		}
		if prepared.Existing {
			t.Fatalf("restart prepare %d invented a descriptor", i)
		}
		restarted.ReleasePrepared(prepared)
	}
}

package placement

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/zeebo/xxh3"
)

// The baseline control records a new explicit capability, not a scalar bug.
func TestPublishBatchAPIIsExplicit(t *testing.T) {
	for _, name := range []string{"PublishBatch", "SetBatchCommitter", "SupportsPublishBatch", "PublishBatchWithProof", "SetBatchWithProofCommitter", "SupportsPublishBatchWithProof"} {
		if _, ok := reflect.TypeOf((*Store)(nil)).MethodByName(name); !ok {
			t.Fatalf("explicit bounded publication API is missing: Store.%s", name)
		}
	}
}

type publicationTestCommit struct {
	prepares atomic.Int64
	commands atomic.Int64
	sequence atomic.Uint64
	gate     chan struct{}
	before   func(context.Context) error
	after    func(context.Context, []clustermeta.DomainPayload) error
}

func installPublicationTestCommit(s *Store) *publicationTestCommit {
	c := &publicationTestCommit{gate: make(chan struct{}, 1)}
	s.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		c.gate <- struct{}{}
		defer func() { <-c.gate }()
		p, err := prepare(ctx, c.sequence.Load()+1)
		if err != nil {
			return err
		}
		return s.Apply(ctx, c.sequence.Add(1), p)
	})
	s.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
		select {
		case c.gate <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		defer func() { <-c.gate }()
		if c.before != nil {
			if err := c.before(ctx); err != nil {
				return err
			}
		}
		c.prepares.Add(1)
		commands, err := prepare(ctx, c.sequence.Load()+1)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		c.commands.Add(int64(len(commands)))
		if c.after != nil {
			return c.after(ctx, commands)
		}
		for _, command := range commands {
			if err := s.Apply(ctx, c.sequence.Add(1), command.Payload); err != nil {
				return err
			}
		}
		return nil
	})
	return c
}
func preparePublication(t *testing.T, s *Store, top *topology, key string, body []byte) Publication {
	t.Helper()
	d, err := clusterdata.NewScopedDescriptor(s.namespaceID, chunk.Hash(body), int64(len(body)), "raw", body)
	if err != nil {
		t.Fatal(err)
	}
	p, err := s.Prepare(t.Context(), key, d)
	if err != nil {
		t.Fatal(err)
	}
	var receipts []clusterdata.Receipt
	if !p.Existing {
		receipts = uploadVolumePlan(t, top, p, body)
	}
	return Publication{p, receipts}
}
func assertPublicationLocksFree(t *testing.T, s *Store) {
	t.Helper()
	if len(s.allocation) != 0 {
		t.Fatal("allocation owner leaked")
	}
	for i, slot := range s.locks {
		if len(slot) != 0 {
			t.Fatalf("stripe %d leaked", i)
		}
	}
}
func TestPublishBatchCanonicalOrderDuplicatesAndOwnership(t *testing.T) {
	top := newTopology(t, 3)
	root := openVolumeStore(t, top, 16, 1)
	early, _ := root.Scope("early")
	if root.SupportsPublishBatch() || early.SupportsPublishBatch() {
		t.Fatal("capability before installation")
	}
	commit := installPublicationTestCommit(root)
	late, _ := root.Scope("late")
	if !early.SupportsPublishBatch() || !late.SupportsPublishBatch() {
		t.Fatal("scope copied rather than shared committer")
	}
	one := preparePublication(t, early, top, "same", []byte("first canonical"))
	two := preparePublication(t, early, top, "different", []byte("second canonical"))
	results, err := early.PublishBatch(t.Context(), []Publication{one, two, one})
	if err != nil || len(results) != 3 || commit.prepares.Load() != 1 || commit.commands.Load() != 2 {
		t.Fatalf("results=%v err=%v prepare/commands=%d/%d", results, err, commit.prepares.Load(), commit.commands.Load())
	}
	if results[0].Reference() != one.Prepared.Record.Reference() || results[2].Reference() != results[0].Reference() {
		t.Fatal("ordered canonical mismatch")
	}
	results[0].Replicas[0].NodeID = "mutated"
	one.Prepared.Record.Replicas[1].NodeID = "mutated-input"
	if results[2].Replicas[0].NodeID == "mutated" || results[2].Replicas[1].NodeID == "mutated-input" {
		t.Fatal("returned results alias inputs or each other")
	}
	volume, err := early.ResolveVolume(t.Context(), two.Prepared.Record.DataVolumeID)
	if err != nil || volume.Objects != 2 || volume.EncodedBytes != int64(len("first canonical")+len("second canonical")) {
		t.Fatalf("duplicate accounting: %+v %v", volume, err)
	}
	// A confirmed stored winner supersedes a differing stale prepared candidate.
	existing := preparePublication(t, early, top, "same", []byte("first canonical"))
	if !existing.Prepared.Existing {
		t.Fatal("expected canonical plan")
	}
	before := commit.commands.Load()
	again, err := early.PublishBatch(t.Context(), []Publication{existing, existing})
	if err != nil || len(again) != 2 || commit.commands.Load() != before {
		t.Fatalf("all-existing emitted command: %v %v", again, err)
	}
	other := preparePublication(t, late, top, "same", []byte("other namespace"))
	out, err := late.PublishBatch(t.Context(), []Publication{other})
	if err != nil || out[0].Descriptor.NamespaceID != "late" || out[0].Reference() == results[2].Reference() {
		t.Fatal("cross-namespace canonical leakage")
	}
	if err := early.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := root.Lookup(t.Context(), "same"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("root saw scoped key: %v", err)
	}
	assertPublicationLocksFree(t, root)
}
func TestPublishBatchSameKeyCodecRaceUsesFirstCanonical(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	c := installPublicationTestCommit(s)
	raw := bytes.Repeat([]byte("repeated representation"), 40)
	first := preparePublication(t, s, top, "content", raw)
	codec, _ := chunk.CPUCodec("gzip")
	var buf bytes.Buffer
	if _, err := codec.Encode(t.Context(), raw, &buf); err != nil {
		t.Fatal(err)
	}
	d, err := clusterdata.NewDescriptor(chunk.Hash(raw), int64(len(raw)), "gzip", buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	p, err := s.Prepare(t.Context(), "content", d)
	if err != nil {
		t.Fatal(err)
	}
	second := Publication{p, uploadVolumePlan(t, top, p, buf.Bytes())}
	out, err := s.PublishBatch(t.Context(), []Publication{second, first})
	if err != nil || len(out) != 2 || out[0].Descriptor.Codec != "gzip" || out[0].Reference() != out[1].Reference() || c.commands.Load() != 1 {
		t.Fatalf("codec canonical: %v %v commands=%d", out, err, c.commands.Load())
	}
	v, _ := s.ResolveVolume(t.Context(), p.Record.DataVolumeID)
	if v.Objects != 1 || v.EncodedBytes != int64(buf.Len()) {
		t.Fatalf("winner accounting: %+v", v)
	}
}
func TestPublishBatchInvalidSuffixIsDefiniteAndDoesNotStealReservations(t *testing.T) {
	cases := []string{"node", "incarnation", "descriptor", "upload", "attempt", "durable", "count", "too-many-receipts", "too-many-replicas", "volume-epoch", "replicas", "expected", "expires", "index-epoch", "scope", "forged-owner"}
	for _, scenario := range cases {
		t.Run(scenario, func(t *testing.T) {
			top := newTopology(t, 3)
			s := openVolumeStore(t, top, 8, 1)
			c := installPublicationTestCommit(s)
			one := preparePublication(t, s, top, "one", []byte("first"))
			two := preparePublication(t, s, top, "two", []byte("second"))
			owner := two
			switch scenario {
			case "node":
				two.Receipts[0].NodeID = two.Receipts[1].NodeID
			case "incarnation":
				two.Receipts[0].StorageIncarnation = "wrong"
			case "descriptor":
				two.Receipts[0].Descriptor.RawHash = chunk.Hash([]byte("wrong"))
			case "upload":
				two.Receipts[0].UploadID = "wrong"
			case "attempt":
				two.Receipts[0].AttemptID = "wrong"
			case "durable":
				two.Receipts[0].DurableAt = time.Time{}
			case "count":
				two.Receipts = two.Receipts[:2]
			case "too-many-receipts":
				two.Receipts = append(two.Receipts, two.Receipts[0])
			case "too-many-replicas":
				two.Prepared.Record.Replicas = append(two.Prepared.Record.Replicas, two.Prepared.Record.Replicas[0])
			case "volume-epoch":
				two.Prepared.VolumeEpoch++
			case "replicas":
				two.Prepared.Record.Replicas = append([]Replica(nil), two.Prepared.Record.Replicas...)
				two.Prepared.Record.Replicas[0].StorageIncarnation = "wrong"
			case "expected":
				two.Prepared.Expected = "missing-current-CAS"
			case "expires":
				two.Prepared.Expires = time.Now().Add(-time.Second)
			case "index-epoch":
				two.Prepared.indexEpoch++
			case "scope":
				two.Prepared.Record.Descriptor.NamespaceID = "foreign"
			case "forged-owner":
				two.Prepared.Key = "forged-key"
			}
			before := c.sequence.Load()
			out, err := s.PublishBatch(t.Context(), []Publication{one, two})
			if err == nil || out != nil || c.commands.Load() != 0 || c.sequence.Load() != before {
				t.Fatalf("bad suffix proposed: %v %v commands=%d", out, err, c.commands.Load())
			}
			if _, err := s.Lookup(t.Context(), "one"); !errors.Is(err, backend.ErrNotFound) {
				t.Fatalf("valid prefix published on plan failure: %v", err)
			}
			if scenario == "forged-owner" || scenario == "volume-epoch" {
				s.reservationMu.Lock()
				_, retained := s.reservations[owner.Prepared.UploadID]
				s.reservationMu.Unlock()
				if !retained {
					t.Fatal("forged plan released someone else's exact reservation")
				}
			}
			assertPublicationLocksFree(t, s)
		})
	}
}
func TestPublishBatchDuplicateReplacementCASUsesVirtualCurrent(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 8, 1)
	c := installPublicationTestCommit(s)
	initial := preparePublication(t, s, top, "replace", []byte("original"))
	if _, err := s.PublishBatch(t.Context(), []Publication{initial}); err != nil {
		t.Fatal(err)
	}
	var replacement []Publication
	for _, body := range [][]byte{[]byte("replacement-one"), []byte("replacement-two")} {
		d, _ := clusterdata.NewDescriptor(chunk.Hash(body), int64(len(body)), "raw", body)
		p, err := s.prepareObject(t.Context(), "replace", d, true, true)
		if err != nil {
			t.Fatal(err)
		}
		replacement = append(replacement, Publication{p, uploadVolumePlan(t, top, p, body)})
	}
	before := c.commands.Load()
	seq := c.sequence.Load()
	out, err := s.PublishBatch(t.Context(), replacement)
	if !errors.Is(err, ErrPlacementChanged) || out != nil || c.commands.Load() != before || c.sequence.Load() != seq {
		t.Fatalf("duplicate old CAS bypassed virtual winner: %v %v", out, err)
	}
	got, err := s.Lookup(t.Context(), "replace")
	if err != nil || got.Reference() != initial.Prepared.Record.Reference() {
		t.Fatal("failed plan changed original canonical")
	}
}
func TestPublishBatchBoundsExpiryAtPrepareAndInputCopy(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 128, 1)
	c := installPublicationTestCommit(s)
	if out, err := s.PublishBatch(t.Context(), nil); err != nil || out != nil || c.prepares.Load() != 0 {
		t.Fatal("empty group acquired consensus")
	}
	p := preparePublication(t, s, top, "bounded", []byte("bounded bytes"))
	if _, err := s.PublishBatch(t.Context(), make([]Publication, MaxPublishBatch+1)); err == nil || c.prepares.Load() != 0 {
		t.Fatal("oversize count entered prepare")
	}
	physical, _ := s.scopedKey(p.Prepared.Key)
	published := map[publicationContent]bool{}
	_, payloads, err := s.planPublicationBatch(t.Context(), []Publication{p}, []string{physical}, 1<<20, published)
	if err != nil || len(payloads) != 1 {
		t.Fatal(err)
	}
	exact := len(payloads[0])
	if _, _, err := s.planPublicationBatch(t.Context(), []Publication{p}, []string{physical}, exact, map[publicationContent]bool{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.planPublicationBatch(t.Context(), []Publication{p}, []string{physical}, exact-1, map[publicationContent]bool{}); err == nil {
		t.Fatal("byte boundary accepted")
	}
	// Input snapshot precedes the resource-owning prepare callback.
	input := []Publication{p}
	c.before = func(context.Context) error {
		input[0].Prepared.Record.Replicas[0].NodeID = "caller mutation"
		input[0].Receipts[0].NodeID = "caller mutation"
		return nil
	}
	many := make([]Publication, MaxPublishBatch)
	for i := range many {
		many[i] = input[0]
	}
	out, err := s.PublishBatch(t.Context(), many)
	if err != nil || len(out) != MaxPublishBatch || c.commands.Load() != 1 {
		t.Fatalf("64/copy: %d %v commands=%d", len(out), err, c.commands.Load())
	}
	stale := preparePublication(t, s, top, "expires-in-queue", []byte("expiry"))
	stale.Prepared.Expires = time.Now().Add(20 * time.Millisecond)
	c.before = func(ctx context.Context) error {
		timer := time.NewTimer(35 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	before := c.commands.Load()
	if _, err := s.PublishBatch(t.Context(), []Publication{stale}); err == nil || c.commands.Load() != before {
		t.Fatal("queued expired plan proposed")
	}
	assertPublicationLocksFree(t, s)
}
func TestPublishBatchStripeOrderCollisionCancellation(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 32, 1)
	installPublicationTestCommit(s)
	bySlot := map[uint64]string{}
	var collision [2]string
	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("collision-%d", i)
		slot := xxh3.HashString(key) % 128
		if old, ok := bySlot[slot]; ok {
			collision = [2]string{old, key}
			break
		}
		bySlot[slot] = key
	}
	if collision[0] == "" {
		t.Fatal("no collision fixture")
	}
	one := preparePublication(t, s, top, collision[0], []byte("collision-one"))
	two := preparePublication(t, s, top, collision[1], []byte("collision-two"))
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, items := range [][]Publication{{one, two}, {two, one}} {
		wg.Add(1)
		go func(items []Publication) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := s.PublishBatch(ctx, items)
			errs <- err
		}(items)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	// Block the higher numeric stripe, then cancel after the first was acquired.
	low, high := "", ""
	for keySlot, key := range bySlot {
		if keySlot == 0 {
			low = key
		}
		if keySlot == 127 {
			high = key
		}
	}
	if low == "" || high == "" {
		for i := 0; i < 10000; i++ {
			k := fmt.Sprintf("ordered-%d", i)
			switch xxh3.HashString(k) % 128 {
			case 0:
				low = k
			case 127:
				high = k
			}
			if low != "" && high != "" {
				break
			}
		}
	}
	s.locks[127] <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		unlock, err := s.lockPublicationKeys(ctx, []string{high, low})
		if unlock != nil {
			unlock()
		}
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for len(s.locks[0]) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(s.locks[0]) != 1 {
		cancel()
		<-s.locks[127]
		<-done
		t.Fatal("did not acquire first stripe")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	<-s.locks[127]
	assertPublicationLocksFree(t, s)
}
func TestPublishBatchUnsupportedAndNoopDoesNotHideOtherErrors(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	p := preparePublication(t, s, top, "unsupported", []byte("unsupported"))
	if _, err := s.PublishBatch(t.Context(), []Publication{p}); !errors.Is(err, ErrPublishBatchUnsupported) {
		t.Fatal(err)
	}
	if len(s.reservations) != 1 {
		t.Fatal("unsupported consumed a reservation")
	}
	c := installPublicationTestCommit(s)
	if _, err := s.PublishBatch(t.Context(), []Publication{p}); err != nil {
		t.Fatal(err)
	}
	existing := preparePublication(t, s, top, "unsupported", []byte("unsupported"))
	original := s.batchCommit
	s.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
		_, err := prepare(ctx, 100)
		return errors.Join(err, clustermeta.ErrIndeterminate)
	})
	if out, err := s.PublishBatch(t.Context(), []Publication{existing}); out != nil || !errors.Is(err, clustermeta.ErrIndeterminate) {
		t.Fatalf("no-op swallowed engine error: %v %v", out, err)
	}
	s.SetBatchCommitter(original)
	if c.commands.Load() != 1 {
		t.Fatal("error wrapper unexpectedly retried")
	}
}

// Keep encoding assertions tied to the original independent native commands.
func TestPublishBatchOriginalMutationVersionAndSharedVolumeBudget(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 3, 1)
	c := installPublicationTestCommit(s)
	a := preparePublication(t, s, top, "a", []byte("a"))
	b := preparePublication(t, s, top, "b", []byte("bb"))
	d := preparePublication(t, s, top, "c", []byte("ccc"))
	c.after = func(ctx context.Context, commands []clustermeta.DomainPayload) error {
		for _, command := range commands {
			payload := command.Payload
			var m indexMutation
			if err := json.Unmarshal(payload, &m); err != nil || m.Version != 1 || m.VolumeEpoch != 1 || m.Record == nil || m.Identity == "" {
				t.Fatalf("changed original mutation: %s %v", payload, err)
			}
			if err := s.Apply(ctx, c.sequence.Add(1), payload); err != nil {
				return err
			}
		}
		return nil
	}
	if out, err := s.PublishBatch(t.Context(), []Publication{a, b, d}); err != nil || len(out) != 3 {
		t.Fatalf("exact volume capacity rejected: %v", err)
	}
	v, _ := s.ResolveVolume(t.Context(), a.Prepared.Record.DataVolumeID)
	if v.Objects != 3 || v.EncodedBytes != 6 {
		t.Fatalf("wrong virtual/native accounting: %+v", v)
	}
}

func TestPublishBatchCommitterMustCompleteExactlyOnePrepare(t *testing.T) {
	for _, mode := range []string{"missing", "repeat", "discard-plan-error"} {
		t.Run(mode, func(t *testing.T) {
			top := newTopology(t, 3)
			s := openVolumeStore(t, top, 4, 1)
			p := preparePublication(t, s, top, "callback", []byte("callback"))
			s.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
				switch mode {
				case "repeat":
					_, _ = prepare(ctx, 1)
					_, _ = prepare(ctx, 1)
				case "discard-plan-error":
					cancelled, cancel := context.WithCancel(ctx)
					cancel()
					_, _ = prepare(cancelled, 1)
				}
				return nil
			})
			out, err := s.PublishBatch(t.Context(), []Publication{p})
			if out != nil || !errors.Is(err, clustermeta.ErrIndeterminate) {
				t.Fatalf("invalid committer confirmed: %v %v", out, err)
			}
			if _, err := s.Lookup(t.Context(), "callback"); !errors.Is(err, backend.ErrNotFound) {
				t.Fatal("invalid committer published")
			}
		})
	}
}
func TestPublishBatchCancelAfterPrepareDoesNotProposeOrRetry(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	c := installPublicationTestCommit(s)
	p := preparePublication(t, s, top, "cancel-plan", []byte("cancel-plan"))
	ctx, cancel := context.WithCancel(t.Context())
	var calls atomic.Int64
	s.SetBatchCommitter(func(call context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
		calls.Add(1)
		_, err := prepare(call, c.sequence.Load()+1)
		if err != nil {
			return err
		}
		cancel()
		return call.Err()
	})
	out, err := s.PublishBatch(ctx, []Publication{p})
	if out != nil || !errors.Is(err, context.Canceled) || calls.Load() != 1 || c.commands.Load() != 0 {
		t.Fatalf("canceled plan retried: %v %v calls=%d", out, err, calls.Load())
	}
	if len(s.reservations) != 0 {
		t.Fatal("definite prepare failure leaked own reservation")
	}
	assertPublicationLocksFree(t, s)
}
func TestPublishBatchCurrentVolumeChangeRejectsWholeGroup(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 2, 1)
	c := installPublicationTestCommit(s)
	one := preparePublication(t, s, top, "one", []byte("one"))
	two := preparePublication(t, s, top, "two", []byte("two"))
	// A real native Apply arriving after local reservation planning is not
	// constrained by this process's RAM reservation counters.
	external := one.Prepared.Record
	external.Descriptor = two.Prepared.Record.Descriptor
	payload, err := json.Marshal(indexMutation{Version: 1, Key: "external", Record: &external, VolumeEpoch: one.Prepared.VolumeEpoch})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(t.Context(), c.sequence.Add(1), payload); err != nil {
		t.Fatal(err)
	}
	before := c.sequence.Load()
	if out, err := s.PublishBatch(t.Context(), []Publication{one, two}); out != nil || !errors.Is(err, ErrPlacementChanged) || c.commands.Load() != 0 || c.sequence.Load() != before {
		t.Fatalf("overfull virtual volume proposed: %v %v", out, err)
	}
}

func TestPublishBatch64IndependentOriginalCommands(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, MaxPublishBatch+1, 1)
	c := installPublicationTestCommit(s)
	input := make([]Publication, MaxPublishBatch)
	for i := range input {
		input[i] = preparePublication(t, s, top, fmt.Sprintf("bounded-%d", i), []byte(fmt.Sprintf("bounded complete body %d", i)))
	}
	before := c.sequence.Load()
	out, err := s.PublishBatch(t.Context(), input)
	if err != nil || len(out) != MaxPublishBatch || c.prepares.Load() != 1 || c.commands.Load() != MaxPublishBatch || publicationNativeMarker(t, s) != before+MaxPublishBatch {
		t.Fatalf("64 independent commands: len=%d err=%v prepares=%d commands=%d", len(out), err, c.prepares.Load(), c.commands.Load())
	}
	if len(s.reservations) != 0 {
		t.Fatal("bounded group leaked reservations")
	}
}
func TestPublishBatchStoredCanonicalWinsOverStalePreparedCodec(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 4, 1)
	c := installPublicationTestCommit(s)
	stale := preparePublication(t, s, top, "racing", []byte("shared logical content"))
	winner := preparePublication(t, s, top, "racing", []byte("shared logical content"))
	if _, err := s.Publish(t.Context(), winner.Prepared, winner.Receipts); err != nil {
		t.Fatal(err)
	}
	before := c.commands.Load()
	out, err := s.PublishBatch(t.Context(), []Publication{stale})
	if err != nil || len(out) != 1 || out[0].Reference() != winner.Prepared.Record.Reference() || c.commands.Load() != before {
		t.Fatalf("stored canonical ignored: %v %v", out, err)
	}
}

// A replicated deletion fence must be evaluated by the same prepare callback
// that orders the placement commit. Checking before the Authority gate would
// let a fence begin land between the check and the proposal.
func TestPublicationAdmissionRunsInsideCommitPrepare(t *testing.T) {
	top := newTopology(t, 3)
	s := openVolumeStore(t, top, 8, 1)
	var inPrepare atomic.Bool
	var prepares atomic.Int64
	s.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		inPrepare.Store(true)
		defer inPrepare.Store(false)
		prepares.Add(1)
		_, err := prepare(ctx, 1)
		return err
	})
	s.SetBatchCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) error {
		inPrepare.Store(true)
		defer inPrepare.Store(false)
		prepares.Add(1)
		_, err := prepare(ctx, 1)
		return err
	})
	// Volume creation during Prepare is itself a publication commit, so reserve
	// the batch plan before the fence is installed.
	publication := preparePublication(t, s, top, "admission-batch", []byte("admitted batch bytes"))
	baseline := prepares.Load()
	s.SetAdmission(func(context.Context) error {
		if !inPrepare.Load() {
			t.Error("placement admission ran outside the Authority prepare")
		}
		return clustermeta.ErrDeletionFenceActive
	})

	if err := s.mutation(t.Context(), indexMutation{Version: 1, Key: "admission-locked", Delete: true}); !errors.Is(err, clustermeta.ErrDeletionFenceActive) {
		t.Fatalf("scalar mutation bypassed the fence: %v", err)
	}
	if _, err := s.Lookup(t.Context(), "admission-locked"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("refused scalar mutation left a record: %v", err)
	}

	if _, err := s.PublishBatch(t.Context(), []Publication{publication}); !errors.Is(err, clustermeta.ErrDeletionFenceActive) {
		t.Fatalf("batch publication bypassed the fence: %v", err)
	}
	if _, err := s.Lookup(t.Context(), "admission-batch"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("refused batch publication left a record: %v", err)
	}
	if prepares.Load()-baseline != 2 {
		t.Fatalf("admission was not evaluated once per refused commit: %d", prepares.Load()-baseline)
	}
	assertPublicationLocksFree(t, s)
}

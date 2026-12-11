//go:build linux

package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// This tests the actual mTLS three-voter barrier/apply/lifetime window. The
// immutable conversion and initialization records below are explicit test
// fixtures, published after these runtimes start. They do not qualify source
// WAL conversion or actual Meta/Auth initialization; product Run tests must
// supply their own real owner publication and first-start chain.
func productCaptureFixture(t *testing.T, service string) (*nativeVerificationFixture, *Authority, ProductInitializationCaptureRequest, ProductInitializationOwner) {
	return productCaptureFixtureWithDomains(t, service, []string{"alpha", "beta"})
}

func productCaptureFixtureWithDomains(t *testing.T, service string, domainNames []string) (*nativeVerificationFixture, *Authority, ProductInitializationCaptureRequest, ProductInitializationOwner) {
	t.Helper()
	f, a, source := newNativeVerificationFixtureWithDomains(t, 3, domainNames, func(cfg *Config) {
		cfg.PeerNodeID = "capture-" + cfg.NodeID
		// Capture validates one durable owner/generation across a real quorum
		// barrier and two observer calls. Keep election churn out of this
		// single-owner protocol test; leader replacement has dedicated fixtures.
		cfg.Hashicorp.Election = 3 * time.Second
	})
	image, err := DecodeAuthoritySnapshotImage(source)
	if err != nil {
		t.Fatal(err)
	}
	manifest := migrationManifestForSnapshotImage(t, image)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	members := make([]HashiCorpTargetMember, 0, len(f.nodes))
	for _, node := range f.nodes {
		c := node.cfg
		members = append(members, HashiCorpTargetMember{NodeID: c.NodeID, Address: c.Hashicorp.Advertise, PeerNodeID: c.PeerNodeID, Incarnation: c.Incarnation, Epoch: c.Epoch, CertificateFingerprint: c.Hashicorp.Transport.PeerCertificates[c.NodeID]})
	}
	target, err := NewHashiCorpTargetManifest(manifest, a.cfg.ClusterID, a.cfg.Hashicorp.GroupID, a.cfg.Hashicorp.Generation, a.cfg.Epoch, members, now)
	if err != nil {
		t.Fatal(err)
	}
	fence := MigrationFence{Format: migrationFenceFormat, FormatVersion: migrationFenceVersion, MigrationID: strings.Repeat("f", 32), AuthorityMigrationID: manifest.MigrationID, NativeMigrationID: strings.Repeat("e", 32), Destination: manifest.Destination, Source: manifest.Source}
	voters := []raft.Member{{ID: manifest.Source.NodeID, Weight: 2, Priority: 10}, {ID: "fixture-source-peer", Weight: 1, Priority: 1}}
	sort.Slice(voters, func(i, j int) bool { return voters[i].ID < voters[j].ID })
	membership := WeightedSourceMembershipEvidence{Format: weightedSourceMembershipEvidenceFormat, FormatVersion: weightedSourceMembershipEvidenceVersion, MigrationID: manifest.MigrationID, SourceDigest: manifest.SourceDigest, SourceFenceID: fence.MigrationID, ClusterID: manifest.Source.ClusterID, NodeID: manifest.Source.NodeID, ConfigHash: raft.ConfigHashForMembers(manifest.Source.ClusterID, voters), Members: voters, CreatedAt: now.Format(time.RFC3339)}
	artifact, err := newAuthoritySnapshotImageArtifact(manifest, source, now)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(image.DomainApplied))
	for name := range image.DomainApplied {
		names = append(names, name)
	}
	sort.Strings(names)
	domains := make([]AuthorityConversionDomain, 0, len(names))
	for _, name := range names {
		domains = append(domains, AuthorityConversionDomain{Domain: name, Applied: image.DomainApplied[name], Bytes: 1, Mode: 0600, SHA256: strings.Repeat("a", 64)})
	}
	receipt, err := NewAuthorityConversionReceipt(manifest, fence, membership, artifact, image, strings.Repeat("b", 64), domains, target, now)
	if err != nil {
		t.Fatal(err)
	}
	seed := firstStartSeedInventory(target)
	seedSHA, err := HashiCorpAuthoritySeedInventorySHA256(target, seed)
	if err != nil {
		t.Fatal(err)
	}
	inventory := HashiCorpTargetStateInventory{Format: hashicorpStateInventoryFormat, FormatVersion: hashicorpStateInventoryVersion, MigrationID: target.MigrationID, TargetDigest: target.TargetDigest, Members: seed.Members, CreatedAt: now.Format(time.RFC3339)}
	inventorySHA, err := HashiCorpTargetStateInventorySHA256(target, inventory)
	if err != nil {
		t.Fatal(err)
	}
	hold, err := BuildHashiCorpFirstStartActivationHoldWithServing(strings.Repeat("a", 32), manifest, target, strings.Repeat("b", 64), seedSHA, now, service)
	if err != nil {
		t.Fatal(err)
	}
	sidecar, err := BuildHashiCorpFirstStartRestore(manifest, target, receipt, seed, a.cfg.NodeID, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := publishAuthorityMigration(a.cfg.Directory, manifest, nil); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(a.cfg.Directory), target); err != nil {
		t.Fatal(err)
	}
	if err := PublishAuthorityConversionReceipt(AuthorityConversionReceiptPath(a.cfg.Directory), receipt); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetStateInventory(AuthorityConversionInventoryPath(a.cfg.Directory), target, inventory); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(a.cfg.Directory), sidecar); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationHold(a.cfg.Directory, hold); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartServingHold(a.cfg.Directory, a.cfg.NodeID, service); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationRelease(a.cfg.Directory, hold, inventorySHA, now); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationComplete(a.cfg.Directory, a.Status().Term, now); err != nil {
		t.Fatal(err)
	}
	receiptSHA, err := AuthorityConversionReceiptSHA256(receipt)
	if err != nil {
		t.Fatal(err)
	}
	holdSHA, err := HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		t.Fatal(err)
	}
	request := ProductInitializationCaptureRequest{Version: 1, AuthorityService: service, RolloutMigrationID: hold.RolloutMigrationID, TargetDigest: target.TargetDigest, ReceiptSHA256: receiptSHA, ActivationHoldSHA256: holdSHA, SourceImageSHA256: AuthoritySnapshotImageSHA256(source), SourceImage: source, Limits: raftstore.ObservationLimits{Records: raftstore.MaxObservationRecords, Bytes: raftstore.MaxObservationBytes}}
	live := a.Status()
	owner := ProductInitializationOwner{Version: 1, AuthorityService: service, ClusterID: live.ClusterID, NodeID: live.NodeID, Incarnation: live.Incarnation, Epoch: live.Epoch, Term: live.Term, Activation: live.Activation}
	if service == "meta" {
		owner.MetaFenceAll = true
		owner.MetaAuthorityBound = true
		owner.MetaServicesOpened = true
	} else {
		owner.AuthBootstrapped = true
	}
	return f, a, request, owner
}
func requireZeroProductCapture(t *testing.T, got ProductInitializationCapture, err error) {
	t.Helper()
	if err == nil || !reflect.DeepEqual(got, ProductInitializationCapture{}) {
		t.Fatalf("capture result not fail-closed: err=%v result=%+v", err, got)
	}
}

func TestProductInitializationCaptureRealWindowAndOwnership(t *testing.T) {
	for _, service := range []string{"meta", "auth"} {
		t.Run(service, func(t *testing.T) {
			f, a, request, owner := productCaptureFixture(t, service)
			sourceBefore := append([]byte(nil), request.SourceImage...)
			journalBefore := a.journalStatus()
			var calls int
			observe := func(_ context.Context, w ProductInitializationWindow) (ProductInitializationOwner, error) {
				calls++
				if !w.Live.Active || w.Live.Activation != owner.Activation || w.Live.DomainApplied["alpha"] != journalBefore.DomainApplied["alpha"] {
					t.Error("observer lost verified owned live generation")
				}
				// Mutation must not affect the other invocation or returned evidence.
				w.Live.DomainApplied["alpha"] = 999
				return owner, nil
			}
			got, err := a.CaptureHashiCorpProductInitialization(f.ctx, request, observe)
			if err != nil {
				t.Fatal(err)
			}
			if calls != 2 || got.Owner != owner || got.Live.Activation != owner.Activation || got.Live.DomainApplied["alpha"] != journalBefore.DomainApplied["alpha"] || got.Durable.Native.SourceImageSHA256 != request.SourceImageSHA256 || got.Durable.Native.Application.Last != journalBefore.Last || got.Binding.ActivationHoldSHA256 != request.ActivationHoldSHA256 || got.Binding.ReceiptSHA256 != request.ReceiptSHA256 || got.Records != got.Durable.Records+18 || got.Bytes <= got.Durable.Bytes {
				t.Fatalf("capture binding differs: %+v calls=%d", got, calls)
			}
			raw, err := json.Marshal(got)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := DecodeProductInitializationCapture(raw)
			if err != nil || !reflect.DeepEqual(got, decoded) {
				t.Fatalf("capture roundtrip differs: %v", err)
			}
			if bytes.Contains(raw, request.SourceImage) || !bytes.Equal(request.SourceImage, sourceBefore) {
				t.Fatal("capture leaked or mutated source image")
			}
			if _, err := os.Lstat(HashiCorpFirstStartServingAuthorizationPath(a.cfg.Directory)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("capture published serving authorization: %v", err)
			}
			if got.Live.DomainApplied["alpha"] = 777; a.Status().DomainApplied["alpha"] == 777 {
				t.Fatal("returned map aliases active application state")
			}
			// A second capture remains valid with legitimate subsequent business state;
			// this API does not classify or authorize that tail as initialization-only.
			if _, err := a.Commit(f.ctx, "alpha", []byte(`{"key":"business","value":"later"}`)); err != nil {
				t.Fatal(err)
			}
			if _, err := a.CaptureHashiCorpProductInitialization(f.ctx, request, func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
				return owner, nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestProductInitializationCaptureRejectsChangedOwnerAndEvidence(t *testing.T) {
	f, a, request, owner := productCaptureFixture(t, "meta")
	observe := func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
		return owner, nil
	}
	for _, name := range []string{"nil-context", "nil-authority", "nil-observer", "wrong-service", "wrong-receipt", "wrong-image-sha", "future-owner", "missing-milestone", "second-owner-retired", "cancel-observer", "missing-leaf", "future-complete", "drift-complete"} {
		t.Run(name, func(t *testing.T) {
			r := request
			ctx := f.ctx
			authority := a
			observer := ProductInitializationObserver(observe)
			calls := 0
			switch name {
			case "nil-context":
				ctx = nil
			case "nil-authority":
				authority = nil
			case "nil-observer":
				observer = nil
			case "wrong-service":
				r.AuthorityService = "auth"
			case "wrong-receipt":
				r.ReceiptSHA256 = strings.Repeat("0", 64)
			case "wrong-image-sha":
				r.SourceImageSHA256 = strings.Repeat("0", 64)
			case "future-owner":
				observer = func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
					o := owner
					o.Term++
					return o, nil
				}
			case "missing-milestone":
				observer = func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
					o := owner
					o.MetaServicesOpened = false
					return o, nil
				}
			case "second-owner-retired":
				observer = func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
					calls++
					if calls == 2 {
						return ProductInitializationOwner{}, ErrNotReady
					}
					return owner, nil
				}
			case "cancel-observer":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(f.ctx)
				defer cancel()
				observer = func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
					cancel()
					return owner, nil
				}
			case "missing-leaf":
				path := HashiCorpFirstStartServingHoldPath(a.cfg.Directory)
				original, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := os.WriteFile(path, original, 0600); err != nil {
						t.Error(err)
					}
				}()
			case "future-complete", "drift-complete":
				path := HashiCorpFirstStartActivationCompletePath(a.cfg.Directory)
				original, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := os.WriteFile(path, original, 0600); err != nil {
						t.Error(err)
					}
				}()
				var complete HashiCorpFirstStartActivationComplete
				if err := json.Unmarshal(original, &complete); err != nil {
					t.Fatal(err)
				}
				if name == "future-complete" {
					complete.ActivatedTerm = a.Status().Term + 1
					raw, err := MarshalHashiCorpFirstStartActivationComplete(complete)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, raw, 0600); err != nil {
						t.Fatal(err)
					}
				} else {
					observer = func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
						calls++
						if calls == 2 {
							complete.ActivatedAt = "2026-12-03T12:00:01Z"
							raw, err := MarshalHashiCorpFirstStartActivationComplete(complete)
							if err != nil {
								return ProductInitializationOwner{}, err
							}
							if err := os.WriteFile(path, raw, 0600); err != nil {
								return ProductInitializationOwner{}, err
							}
						}
						return owner, nil
					}
				}
			}
			got, err := authority.CaptureHashiCorpProductInitialization(ctx, r, observer)
			requireZeroProductCapture(t, got, err)
		})
	}
	// The actual leader-only barrier rejects a real follower, not a forged role.
	for _, node := range f.nodes {
		if node != a {
			got, err := node.CaptureHashiCorpProductInitialization(f.ctx, request, observe)
			requireZeroProductCapture(t, got, err)
			break
		}
	}
	// Retain only the real leader; fresh quorum admission must fail before owner.
	for _, node := range f.nodes {
		if node != a {
			if err := node.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	ctx, cancel := context.WithTimeout(f.ctx, 150*time.Millisecond)
	defer cancel()
	calls := 0
	got, err := a.CaptureHashiCorpProductInitialization(ctx, request, func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
		calls++
		return owner, nil
	})
	requireZeroProductCapture(t, got, err)
	if calls != 0 {
		t.Fatal("lost-quorum capture entered product observer")
	}
}

func TestProductInitializationCaptureCloseJoinsObserver(t *testing.T) {
	f, a, request, owner := productCaptureFixture(t, "auth")
	entered, release := make(chan struct{}), make(chan struct{})
	var released atomic.Bool
	unblock := func() {
		if released.CompareAndSwap(false, true) {
			close(release)
		}
	}
	t.Cleanup(unblock)
	finished := make(chan error, 1)
	go func() {
		_, err := a.CaptureHashiCorpProductInitialization(f.ctx, request, func(ctx context.Context, _ ProductInitializationWindow) (ProductInitializationOwner, error) {
			select {
			case <-entered:
			default:
				close(entered)
			}
			select {
			case <-release:
				return owner, nil
			case <-ctx.Done():
				return ProductInitializationOwner{}, ctx.Err()
			}
		})
		finished <- err
	}()
	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	closed := make(chan error, 1)
	go func() { closed <- a.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close escaped owned observer: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	unblock()
	select {
	case <-finished:
	case <-f.ctx.Done():
		t.Fatal("capture did not join")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-f.ctx.Done():
		t.Fatal("Close did not join")
	}
	got, err := a.CaptureHashiCorpProductInitialization(f.ctx, request, func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
		return owner, nil
	})
	requireZeroProductCapture(t, got, err)
}

func TestProductInitializationCaptureStrictProtocolAndBounds(t *testing.T) {
	f, a, request, owner := productCaptureFixture(t, "auth")
	raw, err := MarshalProductInitializationCaptureRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeProductInitializationCaptureRequest(raw); err != nil || !reflect.DeepEqual(got, request) {
		t.Fatalf("request roundtrip: %v", err)
	}
	for _, bad := range [][]byte{append(append([]byte(nil), raw...), '\n'), append([]byte(`{"unknown":0,`), raw[1:]...), bytes.Replace(raw, []byte(`"version":1`), []byte(`"version":1,"version":1`), 1), []byte(`null`), bytes.Replace(raw, []byte(`"version":1`), []byte(`"version":null`), 1)} {
		if got, err := DecodeProductInitializationCaptureRequest(bad); err == nil || !reflect.DeepEqual(got, ProductInitializationCaptureRequest{}) {
			t.Fatal("accepted noncanonical or invalid request")
		}
	}
	large := request
	large.SourceImage = make([]byte, MaxProductInitializationSourceImageBytes)
	large.SourceImageSHA256 = nativeVerificationSHA(large.SourceImage)
	encoded, err := MarshalProductInitializationCaptureRequest(large)
	if err != nil {
		t.Fatalf("exact source bound rejected by codec: %v", err)
	}
	if len(encoded) > MaxProductInitializationCaptureJSONBytes {
		t.Fatal("source base64 exceeds encoded bound")
	}
	large.SourceImage = append(large.SourceImage, 0)
	large.SourceImageSHA256 = nativeVerificationSHA(large.SourceImage)
	if _, err := MarshalProductInitializationCaptureRequest(large); !errors.Is(err, raftstore.ErrObservationLimit) {
		t.Fatalf("oversize source accepted: %v", err)
	}
	if got, err := DecodeProductInitializationCaptureRequest(make([]byte, MaxProductInitializationCaptureJSONBytes+1)); !errors.Is(err, raftstore.ErrObservationLimit) || !reflect.DeepEqual(got, ProductInitializationCaptureRequest{}) {
		t.Fatal("oversize encoded request accepted")
	}
	small := request
	small.Limits.Bytes = uint64(len(request.SourceImage)) - 1
	if got, err := a.CaptureHashiCorpProductInitialization(f.ctx, small, func(context.Context, ProductInitializationWindow) (ProductInitializationOwner, error) {
		return owner, nil
	}); !errors.Is(err, raftstore.ErrObservationLimit) || !reflect.DeepEqual(got, ProductInitializationCapture{}) {
		t.Fatal("source budget accepted")
	}
	admin := cluster.Principal{ID: "fixture-admin", AccessKeyID: "fixture-key", Roles: []string{"admin"}}
	var calls int
	handler := AdminProductInitializationCaptureHandler(a, "auth", func(_ context.Context, p cluster.Principal, _ ProductInitializationWindow) (ProductInitializationOwner, error) {
		calls++
		if p.AccessKeyID != admin.AccessKeyID {
			return ProductInitializationOwner{}, errors.New("principal lost")
		}
		return owner, nil
	})
	for _, test := range []struct {
		p      cluster.Principal
		method string
		raw    []byte
	}{{cluster.Principal{Roles: []string{"user"}}, MethodMigrationCaptureInit, raw}, {admin, "authority.migration.capture_init_other", raw}, {admin, MethodMigrationCaptureInit, []byte(`{"version":2}`)}} {
		got, err := handler(f.ctx, test.p, test.method, test.raw)
		if err == nil || !reflect.DeepEqual(got, ProductInitializationCapture{}) {
			t.Fatal("admin handler accepted unauthorized/unknown/malformed request")
		}
	}
	if calls != 0 {
		t.Fatal("invalid RPC entered product observer")
	}
	// The fixture's three voters use 100ms election timers. Under a loaded
	// package-parallel `go test ./...` the leader can flip between the fixture's
	// leader wait and this call. The admin handler maps ErrNotLeader to the RPC
	// unavailable code without retaining the typed sentinel, so retry only a
	// call that has not entered the observer: that is the same request, not a
	// replay of already-published evidence.
	var got any
	deadline := time.Now().Add(15 * time.Second)
	for {
		got, err = handler(f.ctx, admin, MethodMigrationCaptureInit, raw)
		var unavailable *cluster.RPCError
		if err == nil || !errors.As(err, &unavailable) || unavailable.Code != cluster.CodeUnavailable || calls != 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2 || got.(ProductInitializationCapture).Owner != owner {
		t.Fatal("admin observer not consumed twice in actual window")
	}
}

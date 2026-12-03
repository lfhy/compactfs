package replica

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// This consumes the online verifier through a real single-voter mTLS Raft
// runtime and the actual namespace, placement and writerlease participants.
// It does not qualify product initialization, migration authorization, RF3,
// multiple voters, cross-host operation or power-loss recovery.
func TestHashiCorpNativeStateVerificationThreeDomains(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EngineNative} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			root := t.TempDir()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = listener.Close() })
			address := listener.Addr().String()
			transport := namespaceStartupHashiCorpTransport(t, "meta")
			transport.Listen = func(network, bind string) (net.Listener, error) {
				if network != "tcp" || bind != address {
					return nil, fmt.Errorf("unexpected verification listener %s %s", network, bind)
				}
				return listener, nil
			}
			cfg := clustermeta.Config{
				Directory: filepath.Join(root, "authority"), ClusterID: "online-native-verification", NodeID: "meta",
				PeerNodeID: "raft:online-native-verification", Incarnation: "native-generation", Epoch: 3,
				Role: clustermeta.Follower, Engine: clustermeta.EngineHashiCorpRaft, EngineVersion: clustermeta.EngineVersionV1,
				ReplicationTimeout: 3 * time.Second,
				Hashicorp: &clustermeta.HashicorpConfig{
					GroupID: "online-native-verification-group", Generation: 1, Bind: address, Advertise: address,
					Members: []hashicorpraft.Member{{ID: "meta", Address: address}}, Transport: transport,
					Heartbeat: 100 * time.Millisecond, Election: 100 * time.Millisecond, LeaderLease: 50 * time.Millisecond,
					SnapshotThreshold: 1 << 20, SnapshotInterval: time.Hour, TrailingLogs: 1, RetainSnapshots: 2,
				},
			}
			node := openNamespaceStartupHashiCorpNode(t, cfg, root, kind)
			if err := node.authority.StartHashiCorpRaft(ctx, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
				t.Fatal(err)
			}
			waitNamespaceSnapshotNode(t, ctx, node.authority)
			namespace, err := meta.OpenNamespace(ctx, node.engine)
			if err != nil {
				t.Fatal(err)
			}
			volume, err := fsformat.New(64 << 10)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := meta.EnsureFormat(ctx, node.engine, volume); err != nil {
				t.Fatal(err)
			}
			beforeFile, err := namespace.Create(ctx, 1, "before-verification", meta.KindFile, 0o600, 1, 1)
			if err != nil {
				t.Fatal(err)
			}
			if err := node.store.BindAuthorityIdentity(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := node.leases.FenceAll(ctx, "before online verification"); err != nil {
				t.Fatal(err)
			}
			token, err := node.leases.Acquire(ctx, writerlease.Request{
				FileID: beforeFile.Inode, WriterID: "source-writer", SessionID: "source-session", HandleID: "source-handle",
				Start: 0, End: 4096, TTL: 3 * time.Minute,
			})
			if err != nil {
				t.Fatal(err)
			}
			source, err := node.authority.CaptureAuthoritySnapshotImage(ctx)
			if err != nil {
				t.Fatal(err)
			}
			sourceSHA := sha256.Sum256(source)
			sourceImage, err := clustermeta.DecodeAuthoritySnapshotImage(source)
			if err != nil {
				t.Fatal(err)
			}
			limits := raftstore.ObservationLimits{Records: raftstore.MaxObservationRecords, Bytes: raftstore.MaxObservationBytes}
			verifyUnchanged := func(label string) clustermeta.HashiCorpDurableStateVerification {
				t.Helper()
				before := captureNamespaceStartupHashiCorpImage(t, ctx, node.authority)
				native := rawNamespaceSnapshot(t, ctx, node.engine.Base())
				leases := node.leases.SnapshotState()
				identity := node.store.StorageIdentity()
				result, err := node.authority.VerifyHashiCorpNativeState(ctx, source, limits)
				if err != nil {
					t.Fatalf("%s verification: %v", label, err)
				}
				if result.Version != 1 || result.SourceImageSHA256 != hex.EncodeToString(sourceSHA[:]) || result.SourceLast != sourceImage.Last || result.SHA256 == "" || len(result.Domains) != 3 {
					t.Fatalf("successful verification did not bind complete source/domain evidence: %+v", result)
				}
				if result.Application.Last != before.Last || result.Application.Committed != before.Committed || result.Application.Applied != before.Applied || result.Application.HeadHash != before.HeadHash || !reflect.DeepEqual(result.Application.DomainApplied, before.DomainApplied) {
					t.Fatalf("verification paired native contents with a different application cut: %+v", result.Application)
				}
				for _, domain := range result.Domains {
					var expectedEntries uint64
					for _, entry := range before.Journal[sourceImage.Last:] {
						if entry.Domain == domain.Domain && entry.Decision == "commit" {
							expectedEntries++
						}
					}
					if domain.SourceApplied != sourceImage.DomainApplied[domain.Domain] || domain.Applied != before.DomainApplied[domain.Domain] || domain.Entries != expectedEntries || domain.SourcePayloadSHA256 == "" || domain.TailSHA256 == "" {
						t.Fatalf("verification failed to bind an actual domain tail: %+v", domain)
					}
				}
				durable, err := node.authority.VerifyHashiCorpDurableState(ctx, source, limits)
				if err != nil {
					t.Fatalf("%s durable verification: %v", label, err)
				}
				if durable.Version != 1 || durable.SHA256 == "" || durable.StoreSHA256 == "" || durable.DurableSHA256 == "" || durable.CoveredThrough != durable.Native.RaftBefore.Applied || durable.Native.SourceImageSHA256 != result.SourceImageSHA256 || !reflect.DeepEqual(durable.Native.Application, result.Application) || !reflect.DeepEqual(durable.Native.Domains, result.Domains) {
					t.Fatalf("durable verification did not retain the same complete native/application proof: %+v", durable)
				}
				after := captureNamespaceStartupHashiCorpImage(t, ctx, node.authority)
				assertNamespaceStartupHashiCorpSameCut(t, before, after)
				if !bytes.Equal(native, rawNamespaceSnapshot(t, ctx, node.engine.Base())) || !reflect.DeepEqual(leases, node.leases.SnapshotState()) || node.store.StorageIdentity() != identity {
					t.Fatal("online verification changed active namespace/leases/placement identity")
				}
				// Repeated captures of this same live placement DB must retain
				// its exact bytes, including metadata; no source rebase occurs.
				if !bytes.Equal(namespaceStartupHashiCorpDomain(t, before, placement.SnapshotDomain).Payload, namespaceStartupHashiCorpDomain(t, after, placement.SnapshotDomain).Payload) {
					t.Fatal("online verification changed complete live placement contents")
				}
				if sha256.Sum256(source) != sourceSHA {
					t.Fatal("online verification modified caller-owned source bytes")
				}
				return durable
			}
			if zero := verifyUnchanged("zero delta without snapshots"); len(zero.Snapshots) != 0 || zero.BaseID != "" {
				t.Fatalf("fresh fixture unexpectedly used a snapshot: %+v", zero)
			}
			tailFile, err := namespace.Create(ctx, 1, "after-verification-source", meta.KindFile, 0o640, 2, 3)
			if err != nil {
				t.Fatal(err)
			}
			if err := node.store.BindAuthorityIdentity(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := node.leases.Acquire(ctx, writerlease.Request{
				FileID: tailFile.Inode, WriterID: "tail-writer", SessionID: "tail-session", HandleID: "tail-handle",
				Start: 4096, End: 8192, TTL: 3 * time.Minute,
			}); err != nil {
				t.Fatal(err)
			}
			tailImage := captureNamespaceStartupHashiCorpImage(t, ctx, node.authority)
			for _, domain := range []string{"namespace", placement.SnapshotDomain, writerlease.Domain} {
				if tailImage.DomainApplied[domain] <= sourceImage.DomainApplied[domain] {
					t.Fatalf("fixture did not advance actual native domain %s beyond source", domain)
				}
			}
			if full := verifyUnchanged("all three domains advanced without snapshots"); len(full.Snapshots) != 0 || full.BaseID != "" {
				t.Fatalf("manual-snapshot fixture published an unexpected automatic snapshot: %+v", full)
			}
			if err := node.leases.Validate(ctx, token); err != nil {
				t.Fatalf("verification changed the original absolute-deadline token: %v", err)
			}
			if err := node.authority.CreateHashiCorpSnapshot(ctx); err != nil {
				t.Fatalf("create actual Raft snapshot: %v", err)
			}
			snapshotted := verifyUnchanged("actual snapshot and compaction")
			if len(snapshotted.Snapshots) != 1 || snapshotted.BaseID != snapshotted.Snapshots[0].ID {
				t.Fatalf("durable proof did not consume the actual published snapshot: %+v", snapshotted)
			}
			actualSnapshot := snapshotted.Snapshots[0]
			if actualSnapshot.Last != tailImage.Last || actualSnapshot.Index <= snapshotted.Native.FSM.Index || len(actualSnapshot.Domains) != 3 {
				t.Fatalf("snapshot did not cover the zero-delta native cut beyond the application-only FSM index: %+v", snapshotted)
			}
			for _, domain := range actualSnapshot.Domains {
				if domain.Entries != 0 || domain.SourceApplied != tailImage.DomainApplied[domain.Domain] || domain.Applied != domain.SourceApplied {
					t.Fatalf("actual snapshot did not verify complete zero-tail native contents: %+v", domain)
				}
			}
			// Observe the owned store, rather than reopening the live Raft DB.
			observed, err := node.authority.ObserveHashiCorp(ctx, limits)
			if err != nil {
				t.Fatal(err)
			}
			if logs := observed.Store.Store.Logs; len(logs) == 0 || logs[0].Index <= 1 {
				t.Fatalf("fixture did not really compact the covered Raft prefix: %+v", logs)
			}

			// Publish a real snapshot containing an unjournaled native record,
			// then restore the active native contents only. Its CRC, envelope,
			// journal and watermarks stay valid. The new durable verifier must
			// reject the persisted snapshot's complete zero-tail contents even
			// though the original-source verifier still accepts the active DB.
			beforeSnapshotDrift, err := node.engine.currentSnapshotFingerprint(ctx)
			if err != nil {
				t.Fatal(err)
			}
			const driftKey = "durable-snapshot-content-negative-control"
			if err := node.engine.Base().Update(ctx, func(tx meta.Tx) error {
				return tx.Put([]byte("format"), []byte(driftKey), []byte("same-cut-extra-native-record"))
			}); err != nil {
				t.Fatal(err)
			}
			syncer, ok := node.engine.Base().(meta.Syncer)
			if !ok {
				t.Fatal("real namespace fixture lacks native Sync")
			}
			if err := syncer.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			assertNamespaceStartupHashiCorpSameCut(t, tailImage, captureNamespaceStartupHashiCorpImage(t, ctx, node.authority))
			if err := node.authority.CreateHashiCorpSnapshot(ctx); err != nil {
				t.Fatalf("publish actual same-cut native-corrupt snapshot: %v", err)
			}
			if err := node.engine.Base().Update(ctx, func(tx meta.Tx) error {
				return tx.Delete([]byte("format"), []byte(driftKey))
			}); err != nil {
				t.Fatal(err)
			}
			if err := syncer.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			afterSnapshotDrift, err := node.engine.currentSnapshotFingerprint(ctx)
			if err != nil || beforeSnapshotDrift != afterSnapshotDrift {
				t.Fatalf("snapshot-only negative control did not restore exact active logical contents: before=%+v after=%+v err=%v", beforeSnapshotDrift, afterSnapshotDrift, err)
			}
			if _, err := node.authority.VerifyHashiCorpNativeState(ctx, source, limits); err != nil {
				t.Fatalf("original source no longer verifies the restored active native state: %v", err)
			}
			nativeBeforeRejection := rawNamespaceSnapshot(t, ctx, node.engine.Base())
			leasesBeforeRejection := node.leases.SnapshotState()
			durableRejected, err := node.authority.VerifyHashiCorpDurableState(ctx, source, limits)
			if !errors.Is(err, errNamespaceSnapshot) || !strings.HasPrefix(err.Error(), "verify persisted snapshot domain \"namespace\": ") || !reflect.DeepEqual(durableRejected, clustermeta.HashiCorpDurableStateVerification{}) {
				t.Fatalf("same-cut corrupt persisted snapshot did not fail on complete namespace contents with zero result: result=%+v err=%v", durableRejected, err)
			}
			if !bytes.Equal(nativeBeforeRejection, rawNamespaceSnapshot(t, ctx, node.engine.Base())) || !reflect.DeepEqual(leasesBeforeRejection, node.leases.SnapshotState()) {
				t.Fatal("rejected persisted-snapshot verification changed active native contents")
			}
			assertNamespaceStartupHashiCorpSameCut(t, tailImage, captureNamespaceStartupHashiCorpImage(t, ctx, node.authority))
			cut := captureNamespaceStartupHashiCorpImage(t, ctx, node.authority)
			if err := node.engine.Base().Update(ctx, func(tx meta.Tx) error {
				return tx.Put([]byte("uncommitted-native-record"), []byte("key"), []byte("same-marker-different-content"))
			}); err != nil {
				t.Fatal(err)
			}
			// This mutation does not touch the replicated sequence marker.
			// A verifier which only checks cuts would accept it incorrectly.
			corrupt := rawNamespaceSnapshot(t, ctx, node.engine.Base())
			result, err := node.authority.VerifyHashiCorpNativeState(ctx, source, limits)
			if err == nil || !reflect.DeepEqual(result, clustermeta.HashiCorpNativeStateVerification{}) {
				t.Fatalf("accepted same-watermark native corruption or leaked partial evidence: result=%+v err=%v", result, err)
			}
			durableResult, err := node.authority.VerifyHashiCorpDurableState(ctx, source, limits)
			if !errors.Is(err, errNamespaceSnapshot) || !reflect.DeepEqual(durableResult, clustermeta.HashiCorpDurableStateVerification{}) {
				t.Fatalf("durable verifier accepted same-watermark active native corruption or leaked partial evidence: result=%+v err=%v", durableResult, err)
			}
			if !bytes.Equal(corrupt, rawNamespaceSnapshot(t, ctx, node.engine.Base())) {
				t.Fatal("rejected verification repaired or rewrote the active namespace")
			}
			assertNamespaceStartupHashiCorpSameCut(t, cut, captureNamespaceStartupHashiCorpImage(t, ctx, node.authority))
			if sha256.Sum256(source) != sourceSHA {
				t.Fatal("rejected verification modified source bytes")
			}
			node.close(t)
			probe, err := net.Listen("tcp", address)
			if err != nil {
				t.Fatalf("closed verifier fixture retained Raft port: %v", err)
			}
			if err := probe.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

package authority

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

func TestHashiCorpSnapshotStartupReplayActualLifetimeAndMissingTail(t *testing.T) {
	for _, mode := range []string{"restore", "missing-raft-tail", "callback-failure"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = listener.Close() }()
			address := listener.Addr().String()
			cfg := hashicorpMarkerConfig(t, filepath.Join(t.TempDir(), "authority"))
			cfg.Role = Leader
			cfg.ReplicationTimeout = 5 * time.Second
			cfg.Hashicorp.Bind, cfg.Hashicorp.Advertise, cfg.Hashicorp.Members[0].Address = address, address, address
			cfg.Hashicorp.Heartbeat, cfg.Hashicorp.Election, cfg.Hashicorp.LeaderLease = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
			cfg.Hashicorp.Transport.Listen = func(string, string) (net.Listener, error) { return listener, nil }
			open := func(domain *hashicorpStartupPoisonDomain, restore func(context.Context, SnapshotDomain) error) *Authority {
				a, err := Open(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if err := a.Register("domain", domain.apply); err != nil {
					t.Fatal(err)
				}
				if err := a.RegisterWatermark("domain", domain.watermark); err != nil {
					t.Fatal(err)
				}
				p := domain.participant()
				if restore != nil {
					p.Restore = restore
				}
				if err := a.RegisterSnapshotParticipant("domain", p); err != nil {
					t.Fatal(err)
				}
				return a
			}
			wait := func(a *Authority) {
				t.Helper()
				for !a.Status().Active {
					select {
					case <-ctx.Done():
						t.Fatalf("activate: %+v %v", a.Status(), ctx.Err())
					case <-time.After(5 * time.Millisecond):
					}
				}
			}
			firstDomain := &hashicorpStartupPoisonDomain{}
			first := open(firstDomain, nil)
			t.Cleanup(func() {
				if err := first.Close(); err != nil {
					t.Error(err)
				}
			})
			if err := first.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
				_ = first.Close()
				t.Fatal(err)
			}
			wait(first)
			for _, value := range []string{"snapshot", "tail"} {
				if _, err := first.Transact(ctx, "domain", func(context.Context, uint64) ([]byte, error) { return []byte(value), nil }); err != nil {
					t.Fatal(err)
				}
				if value == "snapshot" {
					if err := first.CreateHashiCorpSnapshot(ctx); err != nil {
						t.Fatal(err)
					}
				}
			}
			before := first.journalStatus()
			wm, err := first.readRaftWatermark()
			if err != nil {
				t.Fatal(err)
			}
			if err := first.Close(); err != nil {
				t.Fatal(err)
			}
			if mode == "missing-raft-tail" {
				store, err := raftstore.Open(filepath.Join(cfg.Directory, hashicorpStateDirName, "raft.db"))
				if err != nil {
					t.Fatal(err)
				}
				if err := store.DeleteRange(wm.Index, wm.Index+1); err != nil {
					t.Fatal(err)
				}
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
			}
			listener, err = net.Listen("tcp", address)
			if err != nil {
				t.Fatal(err)
			}
			secondDomain := &hashicorpStartupPoisonDomain{applied: before.Applied}
			var observed context.Context
			var observedImage SnapshotDomain
			calls := 0
			restoreError := errors.New("deliberate after-proof restore error")
			second := open(secondDomain, func(callback context.Context, image SnapshotDomain) error {
				calls++
				observed, observedImage = callback, image
				proof, ok, err := SnapshotStartupReplay(callback, image)
				if err != nil || !ok || proof.Applied != before.DomainApplied["domain"] || len(proof.Entries) != 1 || proof.Entries[0].Sequence != 2 {
					return errors.New("startup callback did not receive exact owned tail")
				}
				if mode == "callback-failure" {
					return restoreError
				}
				// The owner scope has authenticated the tail. This synthetic
				// participant deliberately retains its current native frontier;
				// real namespace/placement/lease tests verify full contents.
				return nil
			})
			defer func() {
				if err := second.Close(); err != nil {
					t.Error(err)
				}
			}()
			startErr := second.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil })
			if mode != "restore" {
				if startErr == nil {
					t.Fatal("failed startup became available")
				}
				if mode == "missing-raft-tail" && (calls != 0 || !errors.Is(startErr, raftstore.ErrObservationState) && !errors.Is(startErr, ErrRaftFSMRestoreOrder)) {
					t.Fatalf("missing tail calls=%d err=%v", calls, startErr)
				}
				if mode == "callback-failure" && !errors.Is(startErr, restoreError) {
					t.Fatalf("callback error=%v", startErr)
				}
				if !equalHashiCorpApplicationCuts(hashicorpApplicationCut(before), hashicorpApplicationCut(second.journalStatus())) {
					t.Fatal("failed proof rewound original application journal")
				}
				if head, err := second.getEntry(before.Last); err != nil || head.Hash != before.HeadHash {
					t.Fatalf("failed proof discarded retained tail: %+v %v", head, err)
				}
			} else {
				if startErr != nil {
					t.Fatal(startErr)
				}
				wait(second)
				if calls != 1 || !equalHashiCorpApplicationCuts(hashicorpApplicationCut(before), hashicorpApplicationCut(second.journalStatus())) {
					t.Fatalf("restore calls=%d status=%+v", calls, second.Status())
				}
				if _, err := second.Transact(ctx, "domain", func(context.Context, uint64) ([]byte, error) { return []byte("after-cold-replay"), nil }); err != nil {
					t.Fatal(err)
				}
			}
			if observed != nil {
				if proof, ok, err := SnapshotStartupReplay(observed, observedImage); ok || err != nil && !errors.Is(err, context.Canceled) || proof.Version != 0 {
					t.Fatalf("escaped Authority scope=%+v %v %v", proof, ok, err)
				}
				if logs, ok, err := hashicorpraft.StartupReplayLogs(observed, wm.Index, wm.Index, raftstore.ObservationLimits{Records: 1, Bytes: 4096}); ok || err != nil && !errors.Is(err, context.Canceled) || logs != nil {
					t.Fatalf("escaped store scope=%+v %v %v", logs, ok, err)
				}
			}
		})
	}
}

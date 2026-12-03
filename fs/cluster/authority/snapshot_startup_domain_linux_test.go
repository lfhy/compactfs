//go:build linux

package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"
)

// These tests exercise only the toy process fixture's participant contract.
// Private bound contexts do not substitute for the real Raft owner proof;
// the existing three-process restart cases exercise that production path.
func TestAuthorityHCDomainSnapshotStartupReplayCompleteContents(t *testing.T) {
	for _, mode := range []string{"retain", "same-watermark-wrong-content", "disk-ram-drift", "missing-domain-tail", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			d, err := newAuthorityHCDomain(t.TempDir(), "namespace")
			if err != nil {
				t.Fatal(err)
			}
			beforePayload := []byte(`{"key":"root","value":"before"}`)
			tailPayload := []byte(`{"key":"tail","value":"after"}`)
			if err := d.apply(t.Context(), 1, beforePayload); err != nil {
				t.Fatal(err)
			}
			participant := d.participant()
			domain := SnapshotDomain{Version: SnapshotDomainVersion, Domain: "namespace", Applied: 1}
			domain.Payload, err = participant.Capture(t.Context(), domain)
			if err != nil {
				t.Fatal(err)
			}
			if err := d.apply(t.Context(), 3, tailPayload); err != nil {
				t.Fatal(err)
			}
			journal := []Entry{{Sequence: 1, Domain: domain.Domain, Decision: "commit", Payload: beforePayload}, {Sequence: 2, Domain: "other", Decision: "commit"}, {Sequence: 3, Domain: domain.Domain, Decision: "commit", Payload: tailPayload}}
			if mode == "missing-domain-tail" {
				journal[2].Domain = "other"
			}
			image := AuthoritySnapshotImage{Last: 1, Domains: []SnapshotDomain{domain}}
			ctx, revoke := bindSnapshotStartupReplay(t.Context(), image, journal, Status{DomainApplied: map[string]uint64{domain.Domain: 3}})
			defer revoke()
			if mode == "same-watermark-wrong-content" {
				d.values["tail"] = "corrupt"
				if err := d.persistLocked(authorityHCDomainImage{Applied: d.applied, Values: d.values}); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "disk-ram-drift" {
				raw, err := json.Marshal(authorityHCDomainImage{Applied: d.applied, Values: map[string]string{"root": "before", "tail": "corrupt"}})
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(d.file, raw, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "cancel" {
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceled
			}
			before, err := os.ReadFile(d.file)
			if err != nil {
				t.Fatal(err)
			}
			values := make(map[string]string, len(d.values))
			for k, v := range d.values {
				values[k] = v
			}
			err = participant.Restore(ctx, domain)
			if mode == "retain" {
				if err != nil || d.restores != 1 {
					t.Fatalf("valid complete reconstruction rejected: restores=%d err=%v", d.restores, err)
				}
			} else if err == nil || d.restores != 0 {
				t.Fatalf("invalid reconstruction accepted: restores=%d err=%v", d.restores, err)
			}
			if mode == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation lost: %v", err)
			}
			after, readErr := os.ReadFile(d.file)
			if readErr != nil || !bytes.Equal(before, after) || d.applied != 3 || !reflect.DeepEqual(d.values, values) {
				t.Fatalf("startup verification changed native state: applied=%d read=%v", d.applied, readErr)
			}
		})
	}
}

func TestAuthorityHCDomainSnapshotLegacyRestoreUnchanged(t *testing.T) {
	d, err := newAuthorityHCDomain(t.TempDir(), "namespace")
	if err != nil {
		t.Fatal(err)
	}
	image := SnapshotDomain{Version: SnapshotDomainVersion, Domain: "namespace", Applied: 1, Payload: []byte(`{"applied":1,"values":{"root":"before"}}`)}
	if err := d.apply(t.Context(), 3, []byte(`{"key":"tail","value":"after"}`)); err != nil {
		t.Fatal(err)
	}
	if err := d.participant().Restore(t.Context(), image); err != nil || d.applied != 1 || d.restores != 1 || !reflect.DeepEqual(d.values, map[string]string{"root": "before"}) {
		t.Fatalf("ordinary unscoped fixture restore changed: applied=%d values=%v err=%v", d.applied, d.values, err)
	}
}
